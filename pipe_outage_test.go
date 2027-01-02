package zmux

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/netx"
	"github.com/djylb/timeshim"
)

func TestLastPipeDoneBeforeRetirement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cc, sc := fakeConfigs(func(c *Config) { c.Multipath.ResumeTimeout = 30 * time.Second })
		e := newMemMPEnv(t, cc, sc)
		cleanupFakeMPEnv(t, e, clk)
		nc, err := e.dial(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		fault := errors.New("carrier lost")
		fc := &faultConn{Conn: nc, err: fault, broken: make(chan struct{})}
		p, err := e.client.AddPipe(t.Context(), NetPipe(fc), PipeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		first, _ := e.client.Pipe(0)
		if err := first.Abort(); err != nil {
			t.Fatal(err)
		}
		advanceClock(clk, time.Second)
		done := p.Done()
		fc.brk()
		synctest.Wait()
		if !e.client.Info().Suspended {
			t.Fatal("not suspended")
		}
		if !p.Stats().EndedAt.IsZero() {
			t.Fatal("retired without a path for PIPE_ABANDON")
		}
		select {
		case <-done:
			if err := p.Wait(); !errors.Is(err, fault) {
				t.Fatalf("Wait: %v", err)
			}
		default:
			t.Fatal("Done still open after carrier failure")
		}
		e.addPipe(t, PipeOptions{})
		advanceClock(clk, time.Second)
		if p.Stats().EndedAt.IsZero() || !errors.Is(p.Wait(), fault) {
			t.Fatal("retirement did not preserve failure")
		}
	})
}

// outageConn pauses both directions of a pausedConn.
type outageConn struct{ *pausedConn }

func (c outageConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	c.mu.Lock()
	paused := c.paused
	c.mu.Unlock()
	if paused != nil {
		<-paused
	}
	return n, err
}

func TestControllerStartsOnSuspect(t *testing.T) {
	for _, name := range []string{"original", "replacement", "both", "full", "single", "full/writes", "single/writes"} {
		t.Run(name, func(t *testing.T) {
			// With only the client's writes blocked, the peer's probes still
			// arrive on the stalled pipe.
			winner, writes := strings.CutSuffix(name, "/writes")
			oldWins := winner == "original"
			full := winner == "full" || winner == "single"
			count := 2
			if winner == "single" {
				count = 1
			}
			synctest.Test(t, func(t *testing.T) {
				clk, cc, sc := fakeConfigs(func(c *Config) {
					c.Multipath.ResumeTimeout = 30 * time.Second
					c.Multipath.SteadyAttachments = count
					if full {
						c.Multipath.JoinHeadroom = new(int)
					}
					c.Scheduling.Liveness.ProbeInterval = time.Second
					c.Scheduling.Liveness.ProbeJitter = -1
				})
				ln := netx.NewChanListener(nil, 0)
				var old []*pausedConn
				e := startMPEnv(t, cc, listenerFor(sc), ln, func(ctx context.Context) (net.Conn, error) {
					nc, err := ln.Dial(ctx, nil)
					if err != nil {
						return nil, err
					}
					p := &pausedConn{Conn: nc}
					old = append(old, p)
					if writes {
						return p, nil
					}
					return outageConn{p}, nil
				})
				cleanupFakeMPEnv(t, e, clk)
				if count == 2 {
					e.addPipe(t, PipeOptions{})
				}
				advanceClock(clk, 3*time.Second)
				var starts atomic.Int32
				release := make(chan struct{})
				candidate := recoveryTestCandidate("repair", "repair", Both)
				candidate.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
					starts.Add(1)
					select {
					case <-ctx.Done():
						return nil, ctx.Err()
					case <-release:
					}
					nc, err := ln.Dial(ctx, nil)
					if err != nil {
						return nil, err
					}
					p := NetPipe(nc)
					p.Carrier = CarrierByteStream
					return []PipeIO{p}, nil
				}
				ctl := newRecoveryTestController(t, ControllerOptions{Domain: "repair", ClockDomain: cc.Runtime.ClockDomain, Candidates: []Candidate{candidate}})
				control, err := ctl.Manage(e.client, SessionTarget{}, ManageOptions{})
				if err != nil {
					t.Fatal(err)
				}
				local, peer := e.client.Pipes(), e.server.Pipes()
				resumeOld := func() {
					for _, p := range old {
						p.resume()
					}
				}
				defer resumeOld()
				for _, p := range old {
					p.pause()
				}
				var upload *Stream
				if count == 1 {
					var err error
					upload, err = e.client.OpenBi(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					if _, err = upload.Write([]byte("upload")); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
				} else {
					for _, conn := range []*Conn{e.client, e.server} {
						for _, p := range conn.Pipes() {
							if err := p.Revalidate(); err != nil {
								t.Fatal(err)
							}
						}
					}
				}
				advanceClock(clk, 250*time.Millisecond)
				if writes && starts.Load() == 0 {
					// A probe arrived after the stall began. Wait out the quiet
					// time it restarted. No other event wakes the controller.
					advanceClock(clk, 250*time.Millisecond)
				}
				v, err := capacityOf(e.client)
				if err != nil || v.Covered&Send != 0 || starts.Load() != 1 || e.client.Info().Suspended {
					t.Fatalf("coverage %v starts %d suspended %t err %v", v.Covered, starts.Load(), e.client.Info().Suspended, err)
				}
				if v.OwnAttachments != count || e.client.Stats().Pipes.Failed != 0 {
					t.Fatal("old path lost before dial returned")
				}
				if oldWins {
					resumeOld()
					advanceClock(clk, 100*time.Millisecond)
				}
				close(release)
				advanceClock(clk, 100*time.Millisecond)
				if writes {
					// The probes may restart the quiet time that the stalled
					// pipe needs before it can be named.
					advanceClock(clk, 500*time.Millisecond)
				}
				v, err = capacityOf(e.client)
				if err != nil || v.Covered != Both {
					t.Fatalf("no recovery: %+v %v", v, err)
				}
				if oldWins && v.OwnAttachments != count {
					t.Fatal("unnecessary join after recovery")
				}
				if !oldWins {
					// The peer retires the old pipe once the client has
					// acknowledged a record on the new one. That record is its
					// PIPE_PING, which waits for the limit of eight a second if
					// the probes of the stalled pipes have used it up.
					for end := clk.Now().Add(time.Second); len(e.server.Pipes()) > count && clk.Now().Before(end); {
						advanceClock(clk, 10*time.Millisecond)
					}
					// Recovery names a suspect even below the cap.
					if v.OwnAttachments != count || len(e.server.Pipes()) != count {
						t.Fatalf("not a one-for-one repair: local %d peer %d", v.OwnAttachments, len(e.server.Pipes()))
					}
					if _, ok := e.client.Pipe(PipeID(count * 2)); !ok {
						t.Fatal("missing replacement")
					}
					for i, pipes := range [][]*Pipe{local, peer} {
						displaced := 0
						for _, p := range pipes {
							if d := p.Diagnostics(); d.ReplacedBy != 0 {
								displaced++
								if d.ReplacedBy != PipeID(count*2) || d.EndedAt.IsZero() && p.Stats().Send.State != OutboundFailed {
									t.Fatalf("side %d: %+v", i, d)
								}
							}
						}
						if displaced != 1 {
							t.Fatalf("side %d: %d pipes replaced", i, displaced)
						}
					}
				}
				if count == 1 {
					st, err := e.server.AcceptBi(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					var data [6]byte
					if _, err = io.ReadFull(st, data[:]); err != nil || string(data[:]) != "upload" {
						t.Fatalf("upload: %q %v", data, err)
					}
					runtime.KeepAlive(upload) // a dropped handle cancels its stream
				}
				echoOnce(t, t.Context(), e.client, e.server)
				if winner == "both" {
					resumeOld()
				}
				advanceClock(clk, 4*time.Second)
				if winner == "both" && e.client.Stats().Pipes.Failed != 1 {
					t.Fatal("expected only the named pipe to retire")
				}
				if e.server.inSusp.Load() || e.lst.budget.LargestSuspended() != nil {
					t.Fatal("suspect paths charged as a suspension")
				}
				if starts.Load() != 1 || e.client.Stats().Suspensions != 0 {
					t.Fatal("repeated recovery or suspension")
				}
				e.client.peek(func() {
					if control.recoveryNeed != 0 {
						t.Error("unsettled recovery demand")
					}
				})
			})
		})
	}
}

// All pipes of a session at its cap stall, and the dial that would replace one
// is silent. When the network changes, the next dial starts at once and takes
// the place of exactly one stalled pipe. An old dial that ignores its end
// keeps a carrier of the headroom; what it still returns is closed and takes
// no pipe's place.
func TestNetworkChangeDuringRepair(t *testing.T) {
	for _, count := range []int{1, 2} {
		for i := range 4 {
			rekey, deaf := i&1 != 0, i&2 != 0
			t.Run(fmt.Sprintf("%d/rekey=%v/deaf=%v", count, rekey, deaf), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					cc, sc := bubbleMPConfig(), bubbleMPConfig()
					for _, c := range []*Config{cc, sc} {
						c.Multipath.ResumeTimeout = 30 * time.Second
						c.Multipath.SteadyAttachments = count
						c.Multipath.JoinHeadroom = new(int)
						if deaf {
							*c.Multipath.JoinHeadroom = 1
						}
						c.Scheduling.Liveness.ProbeInterval = time.Second
					}
					ln := netx.NewChanListener(nil, 0)
					var old []*pausedConn
					e := startMPEnv(t, cc, listenerFor(sc), ln, func(ctx context.Context) (net.Conn, error) {
						nc, err := ln.Dial(ctx, nil)
						if err != nil {
							return nil, err
						}
						p := &pausedConn{Conn: nc}
						old = append(old, p)
						return outageConn{p}, nil
					})
					if count == 2 {
						e.addPipe(t, PipeOptions{})
					}
					time.Sleep(3 * time.Second)
					var starts atomic.Int32
					var late atomic.Pointer[countedClose]
					a := recoveryTestCandidate("a", "old", Both)
					a.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
						silent := starts.Add(1) == 1
						if silent && !deaf {
							<-ctx.Done()
							return nil, ctx.Err()
						}
						if silent {
							time.Sleep(4 * time.Second)
							ctx = context.WithoutCancel(ctx)
						}
						nc, err := ln.Dial(ctx, nil)
						if err != nil {
							return nil, err
						}
						if silent {
							c := &countedClose{Conn: nc}
							late.Store(c)
							nc = c
						}
						p := NetPipe(nc)
						p.Carrier = CarrierByteStream
						return []PipeIO{p}, nil
					}
					ctl := newRecoveryTestController(t, ControllerOptions{Domain: "x", ClockDomain: cc.Runtime.ClockDomain,
						Cache: testCarrierCache(t, CarrierCacheOptions{ClockDomain: cc.Runtime.ClockDomain}), Candidates: []Candidate{a}})
					if _, err := ctl.Manage(e.client, SessionTarget{}, ManageOptions{}); err != nil {
						t.Fatal(err)
					}
					for _, p := range old {
						p.pause()
					}
					for _, c := range []*Conn{e.client, e.server} {
						for _, p := range c.Pipes() {
							if err := p.Revalidate(); err != nil {
								t.Fatal(err)
							}
						}
					}
					time.Sleep(time.Second)
					if n := starts.Load(); n != 1 {
						t.Fatalf("%d dials before the change", n)
					}
					if v, err := capacityOf(e.client); err != nil || v.OwnAttachments != count {
						t.Fatalf("a stalled pipe was given up before its replacement: %+v, %v", v, err)
					}
					if rekey {
						if err := ctl.RekeyCandidates(map[CandidateID]string{"a": "new"}); err != nil {
							t.Fatal(err)
						}
					} else {
						e.client.NetworkChanged()
					}
					time.Sleep(100 * time.Millisecond)
					check := func(when string) {
						t.Helper()
						v, err := capacityOf(e.client)
						if err != nil || v.Covered != Both || v.OwnAttachments != count || len(e.server.Pipes()) != count || starts.Load() != 2 {
							t.Fatalf("%s: covered %v, %d own of %d, %v, %d pipes of the server, %d dials", when, v.Covered, v.OwnAttachments, count, err, len(e.server.Pipes()), starts.Load())
						}
					}
					check("after the change")
					if _, ok := e.client.Pipe(PipeID(count * 2)); !ok {
						t.Fatal("the new dial's pipe is missing")
					}
					time.Sleep(5 * time.Second) // the old dial returns
					if c := late.Load(); deaf && (c == nil || c.closes.Load() == 0 || c.writes.Load() != 0) {
						t.Fatal("the late carrier was used or not closed")
					}
					if count == 1 {
						check("after the late carrier")
					}
					echoOnce(t, t.Context(), e.client, e.server)
					if n := e.client.Stats().Suspensions; n != 0 {
						t.Errorf("%d suspensions", n)
					}
				})
			})
		}
	}
}

// countedClose counts the writes and closes of a connection.
type countedClose struct {
	net.Conn
	writes, closes atomic.Int32
}

func (c *countedClose) Write(b []byte) (int, error) {
	c.writes.Add(1)
	return c.Conn.Write(b)
}

func (c *countedClose) Close() error {
	c.closes.Add(1)
	return c.Conn.Close()
}

// deafConn pauses only the reads of a pausedConn.
type deafConn struct{ outageConn }

func (c deafConn) Write(b []byte) (int, error) { return c.Conn.Write(b) }

// Sessions that share a candidate can no longer send: their writes stop, or
// the ACKs do. Each keeps trying and replaces its pipe once the candidate
// works again. Neither input on the old pipe nor ACKs on the new one end the
// repair. The cut is one loss. The server then restarts, which is another
// one, and every session and a host's Open return soon.
func TestSendCutThenRestart(t *testing.T) {
	for _, tc := range []struct {
		cut      string
		sessions int
	}{{"writes", 1}, {"writes", 20}, {"acks", 1}, {"acks", 20}} {
		sessions := tc.sessions
		t.Run(fmt.Sprintf("%s/%d", tc.cut, sessions), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				const cut = 5 * time.Second
				var envs []*mpEnv
				var old []*pausedConn
				var uploads []*Stream
				var refused, dials atomic.Int64
				var down atomic.Bool
				domain := NewClockDomain(timeshim.Real)
				cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: domain})
				for i := range sessions {
					cfg, scfg := bubbleMPConfig(), bubbleMPConfig()
					for _, c := range []*Config{cfg, scfg} {
						c.Runtime.ClockDomain = domain
						c.Multipath.ResumeTimeout = 10 * time.Minute
						c.Multipath.SteadyAttachments = 1
						c.Multipath.JoinHeadroom = new(int)
						c.Scheduling.Liveness.ProbeInterval = time.Second
					}
					ln := netx.NewChanListener(nil, 0)
					e := startMPEnv(t, cfg, listenerFor(scfg), ln, func(ctx context.Context) (net.Conn, error) {
						nc, err := ln.Dial(ctx, nil)
						if err != nil {
							return nil, err
						}
						p := &pausedConn{Conn: nc}
						old = append(old, p)
						if tc.cut == "acks" {
							return deafConn{outageConn{p}}, nil
						}
						return p, nil
					})
					envs = append(envs, e)
					a := recoveryTestCandidate("a", "a", Both)
					a.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
						time.Sleep(20 * time.Millisecond)
						if down.Load() {
							refused.Add(1)
							return nil, errors.New("connection refused")
						}
						dials.Add(1)
						nc, err := ln.Dial(ctx, nil)
						if err != nil {
							return nil, err
						}
						p := NetPipe(nc)
						p.Carrier = CarrierByteStream
						return []PipeIO{p}, nil
					}
					ctl := newRecoveryTestController(t, ControllerOptions{Domain: strconv.Itoa(i), ClockDomain: domain,
						Cache: cache, Candidates: []Candidate{a}})
					e.client.peek(func() { e.client.pipes.get(0).hc.io.Carrier = CarrierByteStream })
					if _, err := ctl.Manage(e.client, SessionTarget{}, ManageOptions{Claims: []MemberClaim{{Candidate: "a", Pipes: []PipeID{0}}}}); err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(3 * time.Second)
				down.Store(true)
				for _, p := range old {
					p.pause()
				}
				for _, e := range envs {
					st, err := e.client.OpenBi(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					uploads = append(uploads, st)
					if _, err := st.Write([]byte("upload")); err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(cut)
				failed := refused.Load()
				down.Store(false)
				covered := func() (n int) {
					for _, e := range envs {
						if v, err := capacityOf(e.client); err == nil && v.Covered == Both {
							n++
						}
					}
					return n
				}
				returned := func(within time.Duration) time.Duration {
					t.Helper()
					start := time.Now()
					for covered() != sessions {
						if time.Since(start) > within {
							t.Fatalf("%d of %d sessions returned in %v", covered(), sessions, within)
						}
						time.Sleep(10 * time.Millisecond)
					}
					return time.Since(start)
				}
				drops := func() dropRun {
					cache.mu.Lock()
					defer cache.mu.Unlock()
					return cache.m[rawKey("a")].drops
				}
				took := returned(cut)
				t.Logf("cut: %d failed dials, back after %v, %+v", failed, took, cache.Score("a", CarrierByteStream, ""))
				if n := dials.Load(); failed < 3 || n != int64(sessions) {
					t.Errorf("%d dials failed, then %d replaced the pipes of %d sessions", failed, n, sessions)
				}
				first := drops()
				if first.paced != 0 {
					t.Errorf("the cut counted as more than one loss: %+v", first)
				}
				before := dials.Load()
				for _, e := range envs {
					if n := e.client.Stats().Suspensions; n != 0 {
						t.Errorf("the cut suspended a client %d times", n)
					}
					for _, p := range e.server.Pipes() {
						_ = p.Abort()
					}
				}
				synctest.Wait()
				if again := drops(); !again.began.After(first.began) {
					t.Errorf("the restart counted as part of the cut: %+v, was %+v", again, first)
				}
				asked, opened := time.Now(), make(chan error, 1)
				host := recoveryTestCandidate("a", "a", Both)
				host.CanStart = true
				host.Opener = func(context.Context, OpenRequest) ([]PipeIO, error) {
					c, s := net.Pipe()
					go func() { _ = envs[0].lst.HandlePipe(context.Background(), NetPipe(s), PipeHint{}) }()
					return []PipeIO{NetPipe(c)}, nil
				}
				cfg := bubbleMPConfig()
				cfg.Runtime.ClockDomain = domain
				ctl := newRecoveryTestController(t, ControllerOptions{Domain: "host", ClockDomain: domain, Cache: cache, Candidates: []Candidate{host}})
				go func() {
					c, _, err := ctl.Open(t.Context(), cfg, SessionTarget{})
					if err == nil {
						c.Abort(0, "")
					}
					opened <- err
				}()
				took = returned(time.Duration(sessions)*100*time.Millisecond + 2*time.Second)
				t.Logf("restart: %d dials, back after %v", dials.Load()-before, took)
				if n := dials.Load() - before; n > int64(sessions)+1 {
					t.Errorf("%d dials after the restart", n)
				}
				if err := <-opened; err != nil || time.Since(asked) > 5*time.Second {
					t.Errorf("Open: %v after %v", err, time.Since(asked))
				}
				for i, e := range envs {
					st, err := e.server.AcceptBi(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					var data [6]byte
					if _, err := io.ReadFull(st, data[:]); err != nil || string(data[:]) != "upload" {
						t.Fatalf("upload: %q %v", data, err)
					}
					runtime.KeepAlive(uploads[i])
					echoOnce(t, t.Context(), e.client, e.server)
				}
			})
		})
	}
}

// The resume grace begins when the last pipe is aborted, also after the
// session was idle.
func TestAbortStartsGraceNow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const grace = 45 * time.Second
		cc, sc := bubbleMPConfig(), bubbleMPConfig()
		cc.Multipath.ResumeTimeout, sc.Multipath.ResumeTimeout = grace, grace
		e := newMemMPEnv(t, cc, sc)
		time.Sleep(time.Minute + time.Second)
		start := time.Now()
		dropPipes(e)
		<-e.server.Context().Done()
		if took := time.Since(start); took != grace {
			t.Errorf("the session ended after %v, want %v", took, grace)
		}
		<-e.client.Context().Done()
	})
}

// heldError is a carrier's error that reaches the session late: reading what
// it wraps waits for release.
type heldError struct {
	error
	release chan struct{}
}

func (e *heldError) Unwrap() error {
	<-e.release
	return e.error
}

// A pipe whose carrier failed reports that error also when the peer's notice
// of the end is handled first, and one that only closed after the notice
// reports none.
func TestCarrierErrorAfterPeerAbort(t *testing.T) {
	for _, tc := range []struct {
		name           string
		failed, leaves bool
	}{{"failed", true, false}, {"failed, retired", true, true}, {"closed", false, false}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				clk, cc, sc := fakeConfigs(func(*Config) {})
				e := newMemMPEnv(t, cc, sc)
				cleanupFakeMPEnv(t, e, clk)
				nc, err := e.dial(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				lost := errors.New("carrier lost")
				late := &heldError{lost, make(chan struct{})}
				fc := &faultConn{Conn: nc, err: late, broken: make(chan struct{})}
				slow := &pausedConn{Conn: nc}
				var carrier net.Conn = outageConn{slow}
				if tc.failed {
					carrier = fc
				}
				p, err := e.client.AddPipe(t.Context(), NetPipe(carrier), PipeOptions{})
				if err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				slow.pause()
				if tc.failed {
					fc.brk()
					synctest.Wait()
				}
				far, _ := e.server.Pipe(p.ID())
				if err := far.Abort(); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				// The pipe retires with the peer's acknowledgement, which may have
				// come already, and after a second at the latest.
				if tc.leaves {
					advanceClock(clk, time.Second)
					if p.Stats().EndedAt.IsZero() {
						t.Error("not retired")
					}
				}
				close(late.release)
				slow.resume()
				err = p.Wait()
				//goland:noinspection GoDirectComparisonOfErrors // a wrapped one has a cause
				if tc.failed && !errors.Is(err, lost) || !tc.failed && err != ErrPipeGone { //nolint:errorlint // no cause at all
					t.Errorf("Wait: %v", err)
				}
				if f := p.Stats().Failure; errors.Is(f, lost) != tc.failed {
					t.Errorf("Failure: %v", f)
				}
			})
		})
	}
}

// network carries connections until it is cut. A cut one passes nothing, not
// even its end.
type network struct {
	mu   sync.Mutex
	back chan struct{} // nil: it carries
}

func (n *network) cut() {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.back = make(chan struct{})
}

func (n *network) restore() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.back != nil {
		close(n.back)
		n.back = nil
	}
}

// wait returns once the network carries, false if done comes first.
func (n *network) wait(done <-chan struct{}) bool {
	n.mu.Lock()
	back := n.back
	n.mu.Unlock()
	if back == nil {
		return true
	}
	select {
	case <-back:
		return true
	case <-done:
		return false
	}
}

// netConn is a client's connection over a network. What it closes during a cut
// the peer never learns.
type netConn struct {
	net.Conn
	n    *network
	end  sync.Once
	done chan struct{}
}

func (n *network) conn(c net.Conn) *netConn {
	return &netConn{Conn: c, n: n, done: make(chan struct{})}
}

func (c *netConn) Read(b []byte) (int, error) {
	n, err := c.Conn.Read(b)
	if !c.n.wait(c.done) {
		return 0, net.ErrClosed
	}
	return n, err
}

func (c *netConn) Write(b []byte) (int, error) {
	if !c.n.wait(c.done) {
		return 0, net.ErrClosed
	}
	return c.Conn.Write(b)
}

func (c *netConn) Close() error {
	c.end.Do(func() {
		c.n.mu.Lock()
		cut := c.n.back != nil
		c.n.mu.Unlock()
		close(c.done)
		if cut {
			_ = c.SetDeadline(time.Unix(1, 0))
			return
		}
		_ = c.Conn.Close()
	})
	return nil
}

type networkEnv struct {
	*mpEnv
	chanLn *netx.ChanListener
	domain *ClockDomain
}

// newNetworkEnv is a session with resume over a network, without a free slot
// if full.
func newNetworkEnv(t *testing.T, full bool) (networkEnv, *network, *timeshim.Fake) {
	t.Helper()
	clk, cc, sc := fakeConfigs(func(c *Config) {
		c.Multipath.ResumeTimeout = 30 * time.Second
		if full {
			c.Multipath.SteadyAttachments, c.Multipath.JoinHeadroom = 1, new(int)
		}
	})
	ln, n := netx.NewChanListener(nil, 0), new(network)
	e := startMPEnv(t, cc, listenerFor(sc), ln, func(ctx context.Context) (net.Conn, error) {
		nc, err := ln.Dial(ctx, nil)
		if err != nil {
			return nil, err
		}
		return n.conn(nc), nil
	})
	cleanupFakeMPEnv(t, e, clk)
	return networkEnv{e, ln, cc.Runtime.ClockDomain}, n, clk
}

// send has each end write to a new stream.
func (e networkEnv) send(t *testing.T) (sent []*Stream) {
	t.Helper()
	for _, c := range []*Conn{e.client, e.server} {
		st, err := c.OpenBi(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Write([]byte("upload")); err != nil {
			t.Fatal(err)
		}
		sent = append(sent, st)
	}
	return sent
}

// repairOver dials ln through n, and counts the dials.
func repairOver(n *network, ln *netx.ChanListener, dials *atomic.Int32) Candidate {
	candidate := recoveryTestCandidate("repair", "repair", Both)
	candidate.Opener = func(ctx context.Context, _ OpenRequest) ([]PipeIO, error) {
		dials.Add(1)
		if !n.wait(ctx.Done()) {
			return nil, ctx.Err()
		}
		nc, err := ln.Dial(ctx, nil)
		if err != nil {
			return nil, err
		}
		p := NetPipe(n.conn(nc))
		p.Carrier = CarrierByteStream
		return []PipeIO{p}, nil
	}
	return candidate
}

// After an outage of a few seconds a session goes on over the connection its
// client dialed when the pipe turned suspect, and loses nothing. Both
// ends keep the old pipe until then and show the suspicion, and the server takes
// the replacement even without a free slot.
func TestOutageGoesOnOverNewPipe(t *testing.T) {
	for _, outage := range []time.Duration{3 * time.Second, 4 * time.Second, 5 * time.Second} {
		for _, full := range []bool{false, true} {
			t.Run(fmt.Sprintf("%v/full=%t", outage, full), func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					e, n, clk := newNetworkEnv(t, full)
					defer n.restore()
					var dials atomic.Int32
					ctl := newRecoveryTestController(t, ControllerOptions{Domain: "repair", ClockDomain: e.domain, Candidates: []Candidate{repairOver(n, e.chanLn, &dials)}})
					if _, err := ctl.Manage(e.client, SessionTarget{}, ManageOptions{}); err != nil {
						t.Fatal(err)
					}
					advanceClock(clk, 3*time.Second)
					n.cut()
					ends := []*Conn{e.client, e.server}
					defer runtime.KeepAlive(e.send(t))
					suspect := func(c *Conn) {
						t.Helper()
						p, ok := c.Pipe(0)
						v, err := capacityOf(c)
						if !ok || err != nil || p.Stats().Send.State != OutboundSuspect || v.Covered&Send != 0 || p.Diagnostics().SuspectCount == 0 {
							t.Errorf("client %t: kept %t, covered %v: %v", c == e.client, ok, v.Covered, err)
						}
					}
					advanceClock(clk, time.Second)
					suspect(e.client)
					suspect(e.server)
					if dials.Load() != 1 {
						t.Errorf("%d dials", dials.Load())
					}
					advanceClock(clk, outage-time.Second)
					suspect(e.client)
					suspect(e.server)
					n.restore()
					advanceClock(clk, 100*time.Millisecond)
					if dials.Load() != 1 {
						t.Errorf("%d dials", dials.Load())
					}
					for i, c := range ends {
						v, err := capacityOf(c)
						if err != nil || c.Info().Suspended || v.Covered != Both || c.Stats().Suspensions != 0 {
							t.Errorf("end %d: suspended %t, %d times, covered %v: %v", i, c.Info().Suspended, c.Stats().Suspensions, v.Covered, err)
						}
						st, err := c.AcceptBi(t.Context())
						if err != nil {
							t.Fatal(err)
						}
						got := make([]byte, 6)
						if _, err := io.ReadFull(st, got); err != nil || string(got) != "upload" {
							t.Errorf("end %d read %q: %v", i, got, err)
						}
					}
				})
			})
		}
	}
}

// An outage that hits every client of a server at once does not suspend them
// together, so MaxSuspended closes none, and all go on as soon as it ends.
func TestCommonOutageKeepsServerSessions(t *testing.T) {
	const sessions, bound = 300, 150
	for _, outage := range []time.Duration{3 * time.Second, 5 * time.Second} {
		t.Run(outage.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				domain := NewClockDomain(timeshim.Real)
				config := func() *Config {
					c := mpConfig()
					c.Runtime.ClockDomain = domain
					c.Multipath.ResumeTimeout = 30 * time.Second
					c.Multipath.SteadyAttachments, c.Multipath.JoinHeadroom = 1, new(int)
					return c
				}
				lc := listenerFor(config())
				lc.MemoryBudget = NewMemoryBudget(-1)
				lc.Limits.MaxSuspended = bound
				lst := mustNewListener(lc)
				ln := netx.NewChanListener(nil, 0)
				go func() {
					for {
						c, err := ln.Accept()
						if err != nil {
							return
						}
						go func() { _ = lst.HandlePipe(context.Background(), NetPipe(c), PipeHint{}) }()
					}
				}()
				var n network
				var dials atomic.Int32
				ends := make([][2]*Conn, sessions)
				ctls := make([]*SessionController, sessions)
				defer func() {
					n.restore()
					for i, e := range ends {
						_ = ctls[i].Close()
						_, _ = e[0].Close(), e[1].Close()
					}
					_, _ = ln.Close(), lst.Close()
				}()
				for i := range ends {
					nc, err := ln.Dial(t.Context(), nil)
					if err != nil {
						t.Fatal(err)
					}
					c, err := Start(t.Context(), NetPipe(n.conn(nc)), RoleClient, config())
					if err != nil {
						t.Fatalf("session %d: %v", i, err)
					}
					s, err := lst.Accept(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					ends[i] = [2]*Conn{c, s}
					ctls[i], err = NewSessionController(ControllerOptions{Domain: strconv.Itoa(i), ClockDomain: domain, Candidates: []Candidate{repairOver(&n, ln, &dials)}})
					if err != nil {
						t.Fatal(err)
					}
					if _, err := ctls[i].Manage(c, SessionTarget{}, ManageOptions{}); err != nil {
						t.Fatal(err)
					}
				}
				time.Sleep(3 * time.Second)
				n.cut()
				var sent []*Stream
				for _, e := range ends {
					for _, c := range e {
						st, err := c.OpenBi(t.Context())
						if err != nil {
							t.Fatal(err)
						}
						if _, err := st.Write([]byte("x")); err != nil {
							t.Fatal(err)
						}
						sent = append(sent, st)
					}
				}
				time.Sleep(outage)
				n.restore()
				time.Sleep(100 * time.Millisecond)
				for _, e := range ends {
					for _, c := range e {
						ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
						st, err := c.AcceptBi(ctx)
						if err == nil {
							_, err = io.ReadFull(st, make([]byte, 1))
						}
						cancel()
						if err != nil {
							t.Fatalf("not delivered after the outage: %v", err)
						}
					}
				}
				runtime.KeepAlive(sent)
				time.Sleep(10 * time.Second)
				var closed, uncovered int
				var suspensions [2]uint64
				for _, e := range ends {
					for i, c := range e {
						if c.closingNow() {
							closed++
						} else if v, err := capacityOf(c); err != nil || v.Covered != Both {
							uncovered++
						}
						suspensions[i] += c.Stats().Suspensions
					}
				}
				t.Logf("%d dials, suspensions %v", dials.Load(), suspensions)
				// The old pipes return while the peers take their replacements.
				if closed != 0 || uncovered != 0 || suspensions != [2]uint64{} {
					t.Errorf("%d ends closed, %d not covered, suspensions %v", closed, uncovered, suspensions)
				}
			})
		})
	}
}
