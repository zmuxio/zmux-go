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
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/internal/carrierio"
	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/join"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

func checkPendingEmpty(t *testing.T, l *Listener) {
	t.Helper()
	l.pmu.Lock()
	n := l.pending.Total()
	l.pmu.Unlock()
	if n != 0 {
		t.Fatalf("setup still holds %d pending slots", n)
	}
}

// A live runner and a normal handler share the paired join's setup. The
// unused direction may block in CloseWrite after the handler gives back its slot.
func TestSplitJoinUnusedHalfHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		const token = "AAAAAAAAAAAAAAAAAAAAAA"
		for _, upFirst := range []bool{true, false} {
			up, read := net.Pipe()
			write, down := net.Pipe()
			gate := &gatedWrite{Conn: write, gate: make(chan struct{}), blocked: make(chan struct{}), nth: -1}
			unblock := sync.OnceFunc(func() { close(gate.gate) })
			t.Cleanup(unblock)
			setup, lifetime := make(chan error, 1), make(chan error, 1)
			arrival, err := e.lst.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
			if err != nil {
				t.Fatal(err)
			}
			run, err := arrival.Take(ctx, PipeIO{W: gate}, PipeHint{Pair: token})
			if err != nil {
				t.Fatal(err)
			}
			uplink := func() { setup <- e.lst.HandlePipe(ctx, PipeIO{R: read}, PipeHint{Pair: token, Uplink: true}) }
			downlink := func() { lifetime <- run(ctx) }
			first, second := uplink, downlink
			if !upFirst {
				first, second = second, first
			}
			go first()
			synctest.Wait()
			go second()
			p, err := e.client.AddPipe(ctx, PipeIO{R: down, W: up}, PipeOptions{Direction: DirectionSendOnly})
			if err != nil {
				t.Fatal(err)
			}
			<-gate.blocked
			synctest.Wait()
			select {
			case err := <-setup:
				if err != nil {
					t.Fatal(err)
				}
			default:
				t.Fatal("unused CloseWrite blocked the handoff")
			}
			checkPendingEmpty(t, e.lst)
			peer, ok := e.server.Pipe(p.ID())
			if !ok {
				t.Fatal("missing joined pipe")
			}
			if err := peer.Abort(); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			select {
			case err := <-lifetime:
				t.Logf("runner result: %v", err)
				t.Fatal("Take returned before the unused half finished")
			default:
			}
			duplicate := newCountingCarrier()
			if err := e.lst.HandlePipe(ctx, PipeIO{R: duplicate}, PipeHint{Pair: token, Uplink: true}); !errors.Is(err, errRejected) {
				t.Fatalf("live token: %v", err)
			}
			duplicate.checkOnce(t)
			unblock()
			if err := <-lifetime; err != nil {
				t.Fatal(err)
			}
			arrival.Release()
			_ = down.Close()
			// The next iteration reuses the token, with the other arrival order.
		}
	})
}

type countedInput struct {
	io.Reader
	closes int
}

func (r *countedInput) Close() error { r.closes++; return nil }

func TestListenerJoinNeedsReplyHalf(t *testing.T) {
	l := mustNewListener(&ListenerConfig{OnReject: func(RejectInfo) RejectAction {
		t.Error("one-way carrier reached join verification")
		return RejectClose
	}})
	defer func() { _ = l.Close() }()
	// A classified input without a reply direction never enters the handshake parser.
	r := &countedInput{Reader: bytes.NewReader([]byte{join.ProfileJoin, 0xff})}
	a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.HandlePipe(t.Context(), PipeIO{R: r}, PipeHint{}); !errors.Is(err, errRejected) {
		t.Fatalf("one-way join: %v", err)
	}
	if r.closes != 1 || l.Stats().Rejected != 1 {
		t.Fatalf("closes %d, rejected %d", r.closes, l.Stats().Rejected)
	}
	checkPendingEmpty(t, l)
}

type notifiedLane struct {
	net.Conn
	session *Conn
	key     any
	taken   chan struct{}
}

func (r *notifiedLane) CarrierConn() any { _ = r.session.Stats(); return r.key }
func (r *notifiedLane) CarrierTaken()    { _ = r.session.Stats(); close(r.taken) }

type blockedCloseConn struct {
	net.Conn
	entered, gate chan struct{}
}

func (w *blockedCloseConn) Close() error { close(w.entered); <-w.gate; return w.Conn.Close() }

// Both identity sampling at join commit and the earlier nesting check may
// reenter the session. A trusted join preserves the carrier's identity.
func TestJoinCarrierIdentityOutsideLock(t *testing.T) {
	cfg := mpConfig()
	cfg.Security.AllowRecordMode = func(RecordPolicyInput, RecordMode, any) bool { return true }
	e := newMPEnv(t, cfg, cfg)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	a, b := net.Pipe()
	r := &notifiedLane{Conn: b, key: new(int), session: e.server, taken: make(chan struct{})}
	done := make(chan error, 1)
	go func() { done <- e.lst.HandlePipe(ctx, PipeIO{R: r, W: r}, PipeHint{}) }()
	if _, err := e.client.AddPipe(ctx, NetPipe(a), PipeOptions{RecordMode: Set(RecordTrusted)}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// HS-04, HS-31.
func TestListenerLaneUnusedHalfHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cc, sc := mpConfig(), mpConfig()
		cc.Multipath.MaxLanes, sc.Multipath.MaxLanes = 4, 4
		e := newMemMPEnv(t, cc, sc)
		e.lst.Drain("new sessions only")
		key := new(int)
		var laneKey [16]byte
		e.server.locked(func() { e.server.s.SetCarrierConn(0, key); laneKey, _ = e.server.s.LaneKey() })
		a, b := net.Pipe()
		d, w := net.Pipe()
		defer func() { _ = d.Close() }()
		writer := &blockedCloseConn{Conn: w, entered: make(chan struct{}), gate: make(chan struct{})}
		unblock := sync.OnceFunc(func() { close(writer.gate) })
		defer unblock()
		r := &notifiedLane{Conn: b, session: e.server, key: key, taken: make(chan struct{})}
		result := make(chan error, 1)
		go func() { result <- e.lst.HandlePipe(t.Context(), PipeIO{R: r, W: writer}, PipeHint{}) }()
		body := wire.AppendPipeLane(nil, laneKey[:], 0, 1)
		if _, err := a.Write(append(varint.AppendVarint(nil, uint64(len(body))), body...)); err != nil {
			t.Fatal(err)
		}
		readParamsRecord(t, d)
		<-r.taken
		<-writer.entered
		synctest.Wait()
		select {
		case err := <-result:
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatal("lane handoff waited for its unused writer")
		}
		checkPendingEmpty(t, e.lst)
		_ = a.Close()
		e.server.Abort(0, "")
		synctest.Wait()
		select {
		case <-e.server.Done():
			t.Fatal("session finished while lane cleanup was blocked")
		default:
		}
		unblock()
		<-e.server.Done()
	})
}

// HS-43.
func TestSplitSessionConfigCancellation(t *testing.T) {
	for _, reason := range []string{"requests", "listener"} {
		t.Run(reason, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := mpConfig()
				cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
				entered := make(chan struct{})
				l := mustNewListener(&ListenerConfig{Config: cfg, SessionConfig: func(ctx context.Context, _ *SessionRequest) (*Config, error) {
					close(entered)
					<-ctx.Done()
					return nil, ctx.Err()
				}})
				defer func() { _ = l.Close() }()
				first, stopFirst := context.WithCancel(t.Context())
				defer stopFirst()
				second, stopSecond := context.WithCancel(t.Context())
				defer stopSecond()
				a, b := net.Pipe()
				c, d := net.Pipe()
				const token = "AAAAAAAAAAAAAAAAAAAAAA"
				type res struct {
					err   error
					first bool
				}
				result := make(chan res, 2)
				go func() { result <- res{l.HandlePipe(first, PipeIO{R: b}, PipeHint{Pair: token, Uplink: true}), true} }()
				go func() { result <- res{l.HandlePipe(second, PipeIO{W: c}, PipeHint{Pair: token}), false} }()
				client := make(chan error, 1)
				go func() {
					c, err := Start(t.Context(), PipeIO{R: d, W: a}, RoleClient, cfg)
					if err == nil {
						err = c.Wait()
					}
					client <- err
				}()
				<-entered
				stopFirst()
				synctest.Wait()
				select {
				case r := <-result:
					t.Logf("setup result: %v", r.err)
					t.Fatal("one request cancelled combined setup")
				default:
				}
				if reason == "requests" {
					stopSecond()
				} else {
					_ = l.Close()
				}
				// The halves share one outcome, the combined setup's end: the
				// second request's cancellation ends it with
				// context.Canceled, the listener's Close with net.ErrClosed,
				// whichever step saw it first.
				for range 2 {
					r := <-result
					want := context.Canceled
					if reason == "listener" {
						want = net.ErrClosed
					}
					if !errors.Is(r.err, want) {
						t.Fatalf("setup (first half %v): %v, want %v", r.first, r.err, want)
					}
				}
				checkCancelledBootstrap(t, <-client)
				checkPendingEmpty(t, l)
			})
		})
	}
}

// controlledOpener lets the test retire an attachment with a second open
// in flight. Even an opener returning a writer after cancellation owns a close.
type controlledOpener struct {
	entered chan struct{}
	opened  io.WriteCloser
	late    io.WriteCloser
}

func (o *controlledOpener) OpenLane(ctx context.Context) (io.WriteCloser, error) {
	if o.opened != nil {
		w := o.opened
		o.opened = nil
		return w, nil
	}
	close(o.entered)
	<-ctx.Done()
	return o.late, nil
}

type cleanupWriter struct {
	session       *Conn
	closing, gate chan struct{}
}

func (w *cleanupWriter) Write(p []byte) (int, error) { return len(p), nil }
func (w *cleanupWriter) Close() error {
	_ = w.session.Stats()
	close(w.closing)
	<-w.gate
	return nil
}

// HS-52.
func TestTakeWaitsForLaneCloseAndPendingOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		a, b := net.Pipe()
		arrival, err := e.lst.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
		if err != nil {
			t.Fatal(err)
		}
		defer arrival.Release()
		run, err := arrival.Take(ctx, NetPipe(b), PipeHint{})
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- run(ctx) }()
		p, err := e.client.AddPipe(ctx, NetPipe(a), PipeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		peer, ok := e.server.Pipe(p.ID())
		if !ok {
			t.Fatal("missing pipe")
		}
		active := &cleanupWriter{e.server, make(chan struct{}), make(chan struct{})}
		late := &cleanupWriter{e.server, make(chan struct{}), make(chan struct{})}
		openActive := sync.OnceFunc(func() { close(active.gate) })
		defer openActive()
		openLate := sync.OnceFunc(func() { close(late.gate) })
		defer openLate()
		opener := &controlledOpener{make(chan struct{}), active, late}
		// Exercise the driver's open command directly so the scheduler need not
		// first fill a stream window to request a lane.
		command := func() {
			var action pendingAct
			e.server.locked(func() {
				pd := e.server.pipes.get(uint64(p.ID()))
				pd.opener = opener
				action = e.server.resolveActionLocked(core.Action{Kind: core.ActOpenLane, Pipe: pd.id})
			})
			e.server.doActionContained(action)
		}
		command()
		synctest.Wait()
		command()
		<-opener.entered
		aborted := make(chan error, 1)
		go func() { aborted <- peer.Abort() }()
		<-active.closing
		<-late.closing
		select {
		case err := <-done:
			t.Logf("runner result: %v", err)
			t.Fatal("runner returned before lane closes")
		default:
		}
		openLate()
		select {
		case err := <-done:
			t.Logf("runner result: %v", err)
			t.Fatal("runner returned while the attached writer was closing")
		default:
		}
		openActive()
		if err := <-aborted; err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		if _, err := e.client.Observation().Ping(ctx); err != nil {
			t.Fatal(err)
		}
	})
}

type panicLimitWriter struct{ *countingCarrier }

func (*panicLimitWriter) MaxRecord() int { panic("limit") }
func (w *panicLimitWriter) Close() error { _ = w.countingCarrier.Close(); panic("close") }

// HS-07.
func TestAttachmentCapabilityRollback(t *testing.T) {
	l := mustNewListener(nil)
	defer func() { _ = l.Close() }()
	r := newCountingCarrier()
	w := &panicLimitWriter{newCountingCarrier()}
	if err := l.HandlePipe(t.Context(), PipeIO{R: r, W: w}, PipeHint{}); err == nil {
		t.Fatal("accepted panicking carrier")
	}
	r.checkOnce(t)
	w.checkOnce(t)
	checkPendingEmpty(t, l)
}

func TestAttachmentReadOnlyBootstrap(t *testing.T) {
	l := mustNewListener(&ListenerConfig{SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
		t.Error("read-only bootstrap reached session setup")
		return nil, errRejected
	}})
	defer func() { _ = l.Close() }()
	r := &countedInput{Reader: bytes.NewReader([]byte{9, 0xff, 0x51, 0x53, 0x30, 0x0d, 0x0a, 0x0d, 0x0a, 0})}
	if err := l.HandlePipe(t.Context(), PipeIO{R: r}, PipeHint{}); !errors.Is(err, errRejected) {
		t.Fatalf("bootstrap: %v", err)
	}
	if r.closes != 1 || len(l.accept) != 0 {
		t.Fatal("read-only carrier escaped setup")
	}
	checkPendingEmpty(t, l)
}

func TestAttachmentCancelledFallback(t *testing.T) {
	l := mustNewListener(&ListenerConfig{Admission: &Admission{Decide: func(context.Context, CarrierInfo, []byte) Decision { return Decision{Verdict: VerdictFallback} }},
		Fallback: func(context.Context, *Takeover) { t.Error("called cancelled fallback") }})
	defer func() { _ = l.Close() }()
	a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
	if err != nil {
		t.Fatal(err)
	}
	a.first.handoff = &admissionHandoff{info: &CarrierInfo{}, decision: Decision{Verdict: VerdictTakeover}}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	p := newCountingCarrier()
	if err = a.HandlePipe(ctx, p.pipe(), PipeHint{}); err == nil {
		t.Fatal("accepted cancelled takeover")
	}
	p.checkOnce(t)
	checkPendingEmpty(t, l)
}

type gatedAbort struct {
	entered, abortStarted, abortReturn chan struct{}
}

func (w *gatedAbort) Write(p []byte) (int, error) { return len(p), nil }
func (w *gatedAbort) Close() error                { close(w.entered); <-w.abortStarted; return nil }
func (w *gatedAbort) Abort(error)                 { close(w.abortStarted); <-w.abortReturn }

// HS-51.
func TestAttachmentWaitsForGraceAbort(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &gatedAbort{make(chan struct{}), make(chan struct{}), make(chan struct{})}
		c := &Conn{cfg: &defaultDriverConfig}
		pd := &pipeDrv{c: c, hc: newHalfCloser(PipeIO{W: w})}
		owner := newAttachment(nil, true)
		owner.attach(pd)
		owner.release()
		closed := make(chan struct{})
		go func() { pd.closeGraceful(time.Second); close(closed) }()
		<-w.entered
		<-closed // Close only returned because the deadline fired.
		select {
		case <-owner.done:
			t.Fatal("completion before Abort returned")
		default:
		}
		close(w.abortReturn)
		<-owner.done
	})
}

type panicPeer struct{ *countingCarrier }

func (*panicPeer) CarrierPeer() any { panic("peer") }

// HS-07.
func TestSplitAttachmentPanicReleasesPair(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := mustNewListener(nil)
		defer func() { _ = l.Close() }()
		const token = "AAAAAAAAAAAAAAAAAAAAAA"
		for range 2 {
			r := &countedInput{Reader: bytes.NewReader([]byte{9, 0xff, 0x51, 0x53, 0x30, 0x0d, 0x0a, 0x0d, 0x0a, 0})}
			w := &panicPeer{newCountingCarrier()}
			ended := make(chan error, 1)
			go func() { ended <- l.HandlePipe(t.Context(), PipeIO{W: w}, PipeHint{Pair: token}) }()
			synctest.Wait()
			err := l.HandlePipe(t.Context(), PipeIO{R: r}, PipeHint{Pair: token, Uplink: true})
			if err == nil || !errors.Is(<-ended, err) {
				t.Fatalf("split outcome %v", err)
			}
			w.checkOnce(t)
			if r.closes != 1 {
				t.Fatalf("read closes %d", r.closes)
			}
			synctest.Wait() // the independent parameters write also releases its slot
			checkPendingEmpty(t, l)
		}
	})
}

type gatedIdentity struct {
	net.Conn
	entered, gate chan struct{}
	key           any
}

func (r *gatedIdentity) CarrierConn() any {
	close(r.entered)
	<-r.gate
	return r.key
}

// HS-04.
func TestListenerLaneCancellationBeforeCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		checkPendingEmpty(t, e.lst)
		key := new(int)
		var laneKey [16]byte
		e.server.locked(func() { e.server.s.SetCarrierConn(0, key); laneKey, _ = e.server.s.LaneKey() })
		a, b := net.Pipe()
		defer func() { _ = a.Close() }()
		r := &gatedIdentity{b, make(chan struct{}), make(chan struct{}), key}
		result := make(chan error, 1)
		go func() { result <- e.lst.HandlePipe(t.Context(), PipeIO{R: r}, PipeHint{}) }()
		body := wire.AppendPipeLane(nil, laneKey[:], 0, 1)
		if _, err := a.Write(append(varint.AppendVarint(nil, uint64(len(body))), body...)); err != nil {
			t.Fatal(err)
		}
		select {
		case <-r.entered:
		case err := <-result:
			t.Fatalf("lane ended before the listener cutoff: %v", err)
		}
		_ = e.lst.Close()
		close(r.gate)
		if err := <-result; err == nil {
			t.Fatal("lane committed after listener close")
		}
		checkPendingEmpty(t, e.lst)
	})
}

type requestHalf struct {
	net.Conn
	tail carrierio.RequestTail
}

func (h *requestHalf) RequestTail() *carrierio.RequestTail { return &h.tail }

// HS-40, HS-44.
func TestSplitTokenJoinsRequestTails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		for _, upFirst := range []bool{false, true} {
			for _, finishUp := range []bool{false, true} {
				for _, success := range []bool{false, true} {
					l := mustNewListener(&ListenerConfig{Config: bubbleConfig()})
					t.Cleanup(func() { _ = l.Close() })
					r, up := net.Pipe()
					w, down := net.Pipe()
					u, d := &requestHalf{Conn: r}, &requestHalf{Conn: w}
					const token = "AAAAAAAAAAAAAAAAAAAAAA"
					done := make(chan error, 2)
					offerUp := func() { done <- l.HandlePipe(t.Context(), PipeIO{R: u}, PipeHint{Pair: token, Uplink: true}) }
					arrival, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
					if err != nil {
						t.Fatal(err)
					}
					run, err := arrival.Take(t.Context(), PipeIO{W: d}, PipeHint{Pair: token})
					if err != nil {
						t.Fatal(err)
					}
					physical := make(chan error, 1)
					offerDown := func() { physical <- run(t.Context()) }
					if upFirst {
						go offerUp()
						synctest.Wait()
						go offerDown()
					} else {
						go offerDown()
						synctest.Wait()
						go offerUp()
					}
					if success {
						client, err := Start(t.Context(), PipeIO{R: down, W: up}, RoleClient, bubbleConfig())
						if err != nil {
							t.Fatal(err)
						}
						server, err := l.Accept(t.Context())
						if err != nil {
							t.Fatal(err)
						}
						client.Abort(0, "")
						server.Abort(0, "")
						<-client.Done()
						<-server.Done()
					} else {
						_ = up.Close()
						_ = down.Close()
					}
					setupErr := <-done
					if (setupErr == nil) != success {
						t.Fatalf("setup %v", setupErr)
					}
					synctest.Wait()
					canReuse := func() bool {
						l.mu.Lock()
						defer l.mu.Unlock()
						var key [16]byte
						result, _ := l.pairing.Offer(key, true, u)
						if result == core.PairWait {
							l.pairing.Withdraw(key, u)
						}
						return result == core.PairWait
					}
					first, last := &u.tail, &d.tail
					if !finishUp {
						first, last = last, first
					}
					if canReuse() {
						t.Fatal("token released before request cleanup")
					}
					first.Finish()
					if canReuse() {
						t.Fatal("token released with a live request")
					}
					last.Finish()
					if err := <-physical; !errors.Is(err, setupErr) {
						t.Fatal(err)
					}
					if !canReuse() {
						t.Fatal("last tail retained token")
					}
					_ = l.Close()
				}
			}
		}
	})
}

// HS-07, HS-10, HS-11, HS-12.
func TestAttachmentFallbackCompletion(t *testing.T) {
	for _, mode := range []string{"return", "panic", "cancel", "detach"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			entered, release := make(chan struct{}), make(chan struct{})
			cause := errors.New("fallback gate")
			var kept *Takeover
			l := takeoverEnv(t, 0, func(ctx context.Context, tk *Takeover) {
				close(entered)
				<-release
				switch mode {
				case "detach":
					if err := tk.Detach(); err != nil {
						t.Error(err)
					}
					kept = tk
				case "cancel":
					<-ctx.Done()
				case "panic":
					panic(cause)
				}
			})
			r, w := newCountingCarrier(), newCountingCarrier()
			result := make(chan error, 1)
			go func() { result <- l.HandlePipe(ctx, PipeIO{R: r, W: w}, PipeHint{}) }()
			<-entered
			checkPendingEmpty(t, l)
			if mode == "cancel" {
				cancel()
			}
			close(release)
			if err := <-result; (err != nil) != (mode == "panic") || mode == "panic" && !errors.Is(err, cause) {
				t.Fatalf("result %v", err)
			}
			if kept != nil {
				if r.closes.Load() != 0 || w.closes.Load() != 0 {
					t.Fatal("detached halves closed")
				}
				ClosePipeIO(kept.Pipe())
			}
			r.checkOnce(t)
			w.checkOnce(t)
		})
	}
}

// HS-55.
func TestAttachmentHoldsSlowDecision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		gate, entered := make(chan struct{}), make(chan struct{})
		l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{MaxPending: 1}, Admission: &Admission{PeekTimeout: time.Second, Decide: func(context.Context, CarrierInfo, []byte) Decision {
			close(entered)
			<-gate
			return Decision{Verdict: VerdictAccept}
		}}})
		defer func() { _ = l.Close() }()
		done := make(chan error, 1)
		cc := newCountingCarrier()
		go func() { done <- l.HandlePipe(t.Context(), cc.pipe(), PipeHint{}) }()
		<-entered
		if err := <-done; err == nil {
			t.Fatal("timed out setup succeeded")
		}
		if a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{}); err == nil {
			a.Release()
			t.Fatal("running callback lost its reservation")
		}
		close(gate)
		synctest.Wait()
		checkPendingEmpty(t, l)
		cc.checkOnce(t)
	})
}

// HS-51.
func TestLaneAbortInterruptsClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := &gatedAbort{make(chan struct{}), make(chan struct{}), make(chan struct{})}
		lo := &laneOut{w: w}
		pd := &pipeDrv{c: &Conn{cfg: &defaultDriverConfig}, hc: newHalfCloser(PipeIO{}), lanes: map[uint64]*laneOut{1: lo}}
		owner := newAttachment(nil, true)
		owner.attach(pd)
		owner.release()
		pd.gs.add()
		go func() { defer pd.gs.done(); lo.close(false) }()
		<-w.entered
		go pd.closeAll()
		<-w.abortStarted
		synctest.Wait()
		select {
		case <-owner.done:
			t.Fatal("published while abort was active")
		default:
		}
		close(w.abortReturn)
		<-owner.done
		lo.close(true) // both operations are idempotent
	})
}

// HS-58.
func TestLaneUsesTargetListenerCutoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := mpConfig()
		cfg.Multipath.MaxLanes = 4
		e := newMemMPEnv(t, cfg, cfg)
		other := mustNewListener(nil)
		defer func() { _ = other.Close() }()
		key := new(int)
		var laneKey [16]byte
		e.server.locked(func() { e.server.s.SetCarrierConn(0, key); laneKey, _ = e.server.s.LaneKey() })
		_ = e.lst.Close()
		for _, entry := range []*Listener{nil, other} {
			a, b := net.Pipe()
			r := &notifiedLane{Conn: b, session: e.server, key: key, taken: make(chan struct{})}
			done := make(chan error, 1)
			go func() {
				if entry != nil {
					done <- entry.HandlePipe(t.Context(), PipeIO{R: r}, PipeHint{})
				} else {
					done <- carrierio.RouteLane(t.Context(), PipeIO{R: r})
				}
			}()
			body := wire.AppendPipeLane(nil, laneKey[:], 0, 1)
			if _, err := a.Write(append(varint.AppendVarint(nil, uint64(len(body))), body...)); err != nil {
				t.Fatal(err)
			}
			if err := <-done; err == nil {
				t.Fatal("accepted lane after target listener stopped")
			}
			_ = a.Close()
		}
		echoOnce(t, t.Context(), e.client, e.server)
	})
}

// HS-02. The peer receives the session owner’s CONNECTION_CLOSE after the setup context ends.
func TestBootstrapSetupThroughPhysicalClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
		l := mustNewListener(&ListenerConfig{Config: cfg})
		defer func() { _ = l.Close() }()
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		arrival, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
		if err != nil {
			t.Fatal(err)
		}
		owner := arrival.first
		owner.done = make(chan struct{})
		a, b := net.Pipe()
		half := &requestHalf{Conn: b}
		setup := make(chan error, 1)
		go func() { setup <- arrival.HandlePipe(ctx, PipeIO{R: half, W: half}, PipeHint{}) }()
		client, err := Start(ctx, NetPipe(a), RoleClient, cfg)
		if err != nil {
			t.Fatal(err)
		}
		server, err := l.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := <-setup; err != nil {
			t.Fatal(err)
		}
		checkPendingEmpty(t, l)
		stop()
		echoOnce(t, t.Context(), client, server)
		if err := server.CloseWithError(17, "finished"); err != nil {
			t.Fatal(err)
		}
		var ae *ApplicationError
		if err := client.Wait(); !errors.As(err, &ae) || !ae.Remote || ae.ErrorCode != 17 || ae.ErrorMessage != "finished" {
			t.Fatalf("peer CONNECTION_CLOSE: got %v, want remote application code 17 and reason %q", err, "finished")
		}
		select {
		case <-owner.done:
			t.Fatal("published before request cleanup")
		default:
		}
		half.tail.Finish()
		<-owner.done
	})
}

// HS-55.
func TestHTTPRequestDecisionAfterSetupTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/", bytes.NewBufferString("body"))
		req.Header.Set("X-Route", "first")
		gate := make(chan struct{})
		entered := make(chan struct{})
		got := make(chan string, 1)
		l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{MaxPending: 1}, Admission: &Admission{Peek: 1, PeekTimeout: time.Second, Decide: func(_ context.Context, info CarrierInfo, _ []byte) Decision {
			close(entered)
			<-gate
			if info.Request.Body != http.NoBody {
				t.Error("decision retained request body")
			}
			got <- info.Request.Header.Get("X-Route")
			return Decision{Verdict: VerdictAccept}
		}}})
		defer func() { _ = l.Close() }()
		done := make(chan any, 1)
		go func() {
			defer func() { done <- recover() }()
			l.Adapter().AdmitRequest(httptest.NewRecorder(), req, nil, nil)
		}()
		<-entered
		v := <-done
		err, _ := v.(error)
		if !errors.Is(err, http.ErrAbortHandler) {
			t.Fatalf("timeout %v", v)
		}
		req.Header.Set("X-Route", "changed")
		if a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{}); err == nil {
			a.Release()
			t.Fatal("pending quota escaped slow decision")
		}
		close(gate)
		if route := <-got; route != "first" {
			t.Fatal(route)
		}
		synctest.Wait()
		checkPendingEmpty(t, l)
	})
}

type takeoverAdmissionCarrier struct {
	*countingCarrier
	beforeCommit func()
}

func (c *takeoverAdmissionCarrier) CarrierTaken() { c.beforeCommit() }

// HS-19. Preparation, transfer to the host and callback return are distinct.
// CarrierTaken is the last host capability checked before the commit.
func TestTakeoverStatsAtHostHandoff(t *testing.T) {
	for _, carrier := range []string{"stream", "request", "stream-fallback", "deferred-takeover", "deferred-fallback"} {
		for _, outcome := range []string{"delivered", "cancelled", "callback panic"} {
			t.Run(carrier+"/"+outcome, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var l *Listener
				check := func(want AdmissionStats, variants ...VariantStat) {
					t.Helper()
					if got := l.Stats().Admission; got != want {
						t.Errorf("admission stats %+v, want %+v", got, want)
					}
					if got := l.VariantStats(); !slices.Equal(got, variants) {
						t.Errorf("variant stats %+v, want %+v", got, variants)
					}
				}
				const name = "relay"
				verdict := VerdictTakeover
				want := AdmissionStats{Takeover: 1}
				variant := VariantStat{Name: name, Takeover: 1}
				if carrier == "stream-fallback" || carrier == "deferred-fallback" {
					verdict = VerdictFallback
					want = AdmissionStats{Fallback: 1}
					variant = VariantStat{Name: name, Fallback: 1}
				}
				deferred := carrier == "deferred-takeover" || carrier == "deferred-fallback"
				calls := 0
				l = mustNewListener(&ListenerConfig{
					Admission: &Admission{Decide: func(_ context.Context, info CarrierInfo, _ []byte) Decision {
						if deferred && info.Stage == StageHead {
							return Decision{Verdict: VerdictDefer, Variant: "head"}
						}
						return Decision{Verdict: verdict, Variant: name}
					}},
					Fallback: func(context.Context, *Takeover) {
						calls++
						check(want, variant)
						if outcome == "callback panic" {
							panic("relay failed")
						}
					},
				})
				defer func() { _ = l.Close() }()
				var arrival *Arrival
				if carrier == "request" || deferred {
					req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/", nil)
					var ok bool
					admit := l.Adapter().AdmitRequest
					if deferred {
						admit = l.Adapter().AdmitUpgrade
					}
					arrival, ok = admit(httptest.NewRecorder(), req, nil, nil)
					if !ok {
						t.Fatal("takeover request refused")
					}
					defer arrival.Release()
					if err := arrival.PrepareCarrier(ctx, func(context.Context) error { return nil }); err != nil {
						t.Fatal(err)
					}
					check(AdmissionStats{})
				}
				c := &takeoverAdmissionCarrier{newCountingCarrier(), func() {
					check(AdmissionStats{})
					if outcome == "cancelled" {
						cancel()
					}
				}}
				handle := l.HandlePipe
				if arrival != nil {
					handle = arrival.HandlePipe
				}
				err := handle(ctx, PipeIO{R: c, W: c}, PipeHint{})
				if (err == nil) != (outcome == "delivered") {
					t.Fatalf("HandlePipe returned %v", err)
				}
				if outcome == "cancelled" {
					if calls != 0 {
						t.Fatal("cancelled carrier delivered")
					}
					check(AdmissionStats{Closed: 1}, VariantStat{Name: name, Closed: 1})
				} else {
					if calls != 1 {
						t.Fatalf("host called %d times", calls)
					}
					check(want, variant)
				}
				c.checkOnce(t)
				checkPendingEmpty(t, l)
			})
		}
	}
}

// HS-18.
func TestTakeoverWithoutByteTargetStalls(t *testing.T) {
	for _, asRequest := range []bool{true, false} {
		synctest.Test(t, func(t *testing.T) {
			l := mustNewListener(&ListenerConfig{Admission: &Admission{
				StallMin: time.Minute, StallMax: time.Minute,
				Decide: func(context.Context, CarrierInfo, []byte) Decision {
					return Decision{Verdict: VerdictTakeover}
				},
			}})
			defer func() { _ = l.Close() }()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := make(chan struct{})
			var peer net.Conn
			if asRequest {
				req := httptest.NewRequestWithContext(ctx, http.MethodConnect, "/", nil)
				go func() {
					defer close(done)
					defer func() {
						v, _ := recover().(error)
						if !errors.Is(v, http.ErrAbortHandler) {
							t.Errorf("request ended with %v", v)
						}
					}()
					l.Adapter().AdmitUpgrade(httptest.NewRecorder(), req, nil, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
						t.Error("Takeover reached HTTP Next")
					}))
				}()
			} else {
				a, b := net.Pipe()
				peer = b
				defer func() { _ = peer.Close() }()
				go func() {
					defer close(done)
					if err := l.HandlePipe(ctx, NetPipe(a), PipeHint{}); err == nil {
						t.Error("empty takeover target accepted")
					}
				}()
			}
			synctest.Wait()
			if got := l.Stats().Admission; got != (AdmissionStats{Stalled: 1}) {
				t.Fatal(got)
			}
			if got := l.VariantStats(); len(got) != 0 {
				t.Fatal(got)
			}
			l.pmu.Lock()
			pending := l.pending.Total()
			l.pmu.Unlock()
			if pending != 1 {
				t.Fatalf("pending during stall %d", pending)
			}
			if !asRequest {
				select {
				case <-done:
				default:
					t.Fatal("stream setup still waiting for stall")
				}
			}
			cancel()
			<-done
			synctest.Wait()
			checkPendingEmpty(t, l)
		})
	}
}

// HS-51.
func TestInboundLaneRetirementAbortsUnusedHalf(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cc, sc := mpConfig(), mpConfig()
		cc.Multipath.MaxLanes, sc.Multipath.MaxLanes = 4, 4
		e := newMemMPEnv(t, cc, sc)
		key := new(int)
		var laneKey [16]byte
		e.server.locked(func() { e.server.s.SetCarrierConn(0, key); laneKey, _ = e.server.s.LaneKey() })
		a, b := net.Pipe()
		writer := &gatedAbort{entered: make(chan struct{}), abortStarted: make(chan struct{}), abortReturn: make(chan struct{})}
		r := &notifiedLane{Conn: b, session: e.server, key: key, taken: make(chan struct{})}
		arrival, err := e.lst.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
		if err != nil {
			t.Fatal(err)
		}
		run, err := arrival.Take(t.Context(), PipeIO{R: r, W: writer}, PipeHint{})
		if err != nil {
			t.Fatal(err)
		}
		result := make(chan error, 1)
		go func() { result <- run(t.Context()) }()

		body := wire.AppendPipeLane(nil, laneKey[:], 0, 1)
		if _, err := a.Write(append(varint.AppendVarint(nil, uint64(len(body))), body...)); err != nil {
			t.Fatal(err)
		}
		<-r.taken
		<-writer.entered
		_ = a.Close() // the reader exits before the unused half
		synctest.Wait()
		go e.server.Abort(0, "retire")
		<-writer.abortStarted
		synctest.Wait()
		select {
		case err := <-result:
			t.Fatalf("physical completion %v during Abort", err)
		default:
		}
		close(writer.abortReturn)
		if err := <-result; err != nil {
			t.Fatal(err)
		}
	})
}

// HS-33.
func TestBootstrapPublicationOrdersJoinAndLane(t *testing.T) {
	for _, carrier := range []string{"duplex", "split"} {
		for _, policy := range []string{"publish", "drain", "shutdown"} {
			t.Run(carrier+"/"+policy, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					cc, sc := mpConfig(), mpConfig()
					cc.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
					sc.Runtime.ClockDomain = cc.Runtime.ClockDomain
					cc.Multipath.MaxLanes, sc.Multipath.MaxLanes = 4, 4
					outcomes := make(chan error, 2)
					sc.Hooks.JoinReport = func(_ *Conn, report JoinReport) { err := report.Err; outcomes <- err }
					env := newMemMPEnv(t, cc, sc)
					l := env.lst
					a, b := net.Pipe()
					clientPipe, serverPipe := NetPipe(a), NetPipe(b)
					if carrier == "split" {
						x, y := net.Pipe()
						clientPipe = PairedPipe(NetPipe(a), NetPipe(x))
						serverPipe = PairedPipe(NetPipe(y), NetPipe(b))
					}
					cfg, err := sc.coreConfig(core.RoleResponder, core.RoleResponder)
					if err != nil {
						t.Fatal(err)
					}
					cfg.Local.Locator = []byte("publication-gate")
					started := make(chan *Conn, 1)
					go func() { c, _ := Start(t.Context(), clientPipe, RoleClient, cc); started <- c }()
					owner := newAttachment(l, false)
					defer owner.release()
					l.newBootstrap(owner)
					server, err := startCore(t.Context(), serverPipe, sc, cfg, l, nil, nil, owner)
					if err != nil {
						t.Fatal(err)
					}
					defer server.Abort(0, "")
					client := <-started
					if client == nil {
						t.Fatal("bootstrap failed")
					}
					defer client.Abort(0, "")
					joined, laneDone := make(chan error, 1), make(chan error, 1)
					x, y := net.Pipe()
					go func() { _ = l.HandlePipe(t.Context(), NetPipe(y), PipeHint{}) }()
					go func() { _, err := client.AddPipe(t.Context(), NetPipe(x), PipeOptions{}); joined <- err }()
					identity := new(int)
					server.locked(func() { server.s.SetCarrierConn(0, identity) })
					tx, rx := net.Pipe()
					defer func() { _ = tx.Close() }()
					half := &notifiedLane{Conn: rx, session: server, key: identity, taken: make(chan struct{})}
					// The classifier has matched the lane key. Do not inject synthetic
					// record bytes into the peer's cumulative acknowledgement space.
					go func() {
						owner := newAttachment(l, false)
						defer owner.release()
						_, err := server.acceptLane(t.Context(), owned(PipeIO{R: half}), identity, 0, 1, owner)
						laneDone <- err
					}()
					<-half.taken
					synctest.Wait()
					for _, ch := range []chan error{joined, outcomes, laneDone} {
						select {
						case err := <-ch:
							t.Fatalf("handoff before publication: %v", err)
						default:
						}
					}
					if policy == "drain" {
						l.Drain("late")
					}
					const reason = "shutting down"
					if policy == "shutdown" {
						st, err := env.client.OpenBi(t.Context())
						if err != nil {
							t.Fatal(err)
						}
						if _, err := st.Write([]byte("x")); err != nil {
							t.Fatal(err)
						}
						if _, err := env.server.AcceptBi(t.Context()); err != nil {
							t.Fatal(err)
						}
						go func() { _ = l.Shutdown(t.Context(), 0, reason) }()
						<-l.drain
					}
					refused, err := l.publishBootstrap(t.Context(), server, owner)
					if err != nil || refused != (policy == "shutdown") {
						t.Fatalf("publish %t: %v", refused, err)
					}
					// Refusal precludes authorization. An inbound report
					// exists only for a Join that passed authorization.
					for _, ch := range []chan error{joined, laneDone} {
						if err := <-ch; (err != nil) != refused {
							t.Fatalf("handoff after publication: %v", err)
						}
					}
					if refused {
						synctest.Wait()
						if len(outcomes) != 0 {
							t.Fatal("inbound report before authorization")
						}
						err := client.Wait()
						var se *TransportError
						if !errors.Is(err, ErrConnectionRefused) || !errors.As(err, &se) || se.ErrorMessage != reason {
							t.Fatalf("refusal: %v", err)
						}
					} else if err := <-outcomes; err != nil {
						t.Fatalf("published Join report: %v", err)
					} else if c, err := l.Accept(t.Context()); c != server || err != nil {
						t.Fatal(err)
					}
				})
			})
		}
	}
}

// HS-18, HS-19. A send-only carrier still goes through stall admission.
// With one pending slot the quota keeps that slot free of stalls.
func TestTakeoverStatsWriteOnlyWithoutTarget(t *testing.T) {
	for _, limit := range []int{1, 4} {
		l := mustNewListener(&ListenerConfig{Limits: ListenerLimits{MaxPending: limit}, Admission: &Admission{
			Decide: func(context.Context, CarrierInfo, []byte) Decision {
				return Decision{Verdict: VerdictTakeover, Variant: "send"}
			},
		}})
		t.Cleanup(func() { _ = l.Close() })
		c := newCountingCarrier()
		if err := l.HandlePipe(t.Context(), PipeIO{W: c}, PipeHint{}); err == nil {
			t.Fatal("send-only carrier accepted")
		}
		want := AdmissionStats{Stalled: 1}
		if limit == 1 {
			want = AdmissionStats{StallOverflow: 1}
		}
		if got := l.Stats().Admission; got != want {
			t.Fatalf("limit %d: %+v, want %+v", limit, got, want)
		}
		if got := l.VariantStats(); !slices.Equal(got, []VariantStat{{Name: "send", Stalled: 1}}) {
			t.Fatal(got)
		}
		c.checkOnce(t)
		checkPendingEmpty(t, l)
	}
}

// awaitPublishersBlockedOnSlots waits until n bootstraps are published and
// reserved in the Accept queue, each blocked giving back its slots, and
// checks that the blocked publishers hold neither the listener lock nor
// their session lock. A mutex wait is not durable under synctest, so it
// polls; a publisher still holding a lock fails after the bound.
func awaitPublishersBlockedOnSlots(t *testing.T, l *Listener, n int) {
	t.Helper()
	for range 1_000_000 {
		if l.mu.TryLock() {
			ready := l.queueHeld == n
			l.mu.Unlock()
			if ready {
				conns := l.registry.snapshot(true)
				free := len(conns) == n
				for _, c := range conns {
					if c.sessMu.TryLock() {
						c.sessMu.Unlock()
					} else {
						free = false
					}
				}
				if free {
					return
				}
			}
		}
		runtime.Gosched()
	}
	t.Fatalf("publishers did not reach the slot release without locks (want %d)", n)
}

// HS-02a. Hold the pending-slot lock after reserving an arrival. Publication
// returns the slot before queueing the session for Accept, so neither Accept
// nor HandlePipe completes while the lock is held. Cancelling then cannot
// withdraw the published session: it is accepted and HandlePipe succeeds.
func TestBootstrapCancellationAfterPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
		l := mustNewListener(&ListenerConfig{Config: cfg})
		defer func() { _ = l.Close() }()
		a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		x, y := net.Pipe()
		done := make(chan error, 1)
		l.pmu.Lock()
		release := sync.OnceFunc(l.pmu.Unlock)
		defer release()
		go func() { done <- a.HandlePipe(ctx, NetPipe(y), PipeHint{}) }()
		client, err := Start(t.Context(), NetPipe(x), RoleClient, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer client.Abort(0, "")
		type accepted struct {
			c   *Conn
			err error
		}
		got := make(chan accepted, 1)
		go func() { c, err := l.Accept(t.Context()); got <- accepted{c, err} }()
		awaitPublishersBlockedOnSlots(t, l, 1)
		cancel()
		select {
		case r := <-got:
			t.Fatalf("Accept returned before the slot release: %v", r.err)
		case err := <-done:
			t.Fatalf("setup returned before slot release: %v", err)
		default:
		}
		release()
		r := <-got
		if r.err != nil {
			t.Fatal(r.err)
		}
		server := r.c
		defer server.Abort(0, "")
		if err := <-done; err != nil {
			t.Fatalf("published bootstrap returned %v", err)
		}
		checkPendingEmpty(t, l)
		echoOnce(t, t.Context(), client, server)
	})
}

// A shared carrier can deliver the listener's parameters before the
// listener selects the session. Cancellation then sends a transport close.
func checkCancelledBootstrap(t *testing.T, err error) {
	t.Helper()
	var te *TransportError
	if !errors.As(err, &te) || !te.Remote || te.ErrorCode != 0 {
		t.Fatalf("cancelled bootstrap ended with %v", err)
	}
}

// HS-02a. Compare the same bootstrap when cancellation wins before the
// provisional driver can take ownership. Policy still returns a valid config.
func TestBootstrapCancellationBeforeCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
		l := mustNewListener(&ListenerConfig{Config: cfg, SessionConfig: func(context.Context, *SessionRequest) (*Config, error) {
			cancel()
			return cfg, nil
		}})
		defer func() { _ = l.Close() }()
		x, y := net.Pipe()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(ctx, NetPipe(y), PipeHint{}) }()
		c, err := Start(t.Context(), NetPipe(x), RoleClient, cfg)
		if err == nil {
			err = c.Wait()
		}
		checkCancelledBootstrap(t, err)
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("setup returned %v, want context.Canceled", err)
		}
		if len(l.accept) != 0 {
			t.Fatal("cancelled bootstrap published")
		}
		checkPendingEmpty(t, l)
	})
}

// HS-02a. The undetached carrier closes after the fallback callback exits.
// Gate that close to cancel between the callback's outcome and HandlePipe's return.
func TestFallbackCancellationAfterReturn(t *testing.T) {
	for _, want := range []error{nil, errors.New("host failure")} {
		name := "success"
		if want != nil {
			name = "panic"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			calls := 0
			l := takeoverEnv(t, 0, func(context.Context, *Takeover) {
				calls++
				if want != nil {
					panic(want)
				}
			})
			x, y := net.Pipe()
			defer func() { _ = x.Close() }()
			writer := &blockedCloseConn{Conn: y, entered: make(chan struct{}), gate: make(chan struct{})}
			release := sync.OnceFunc(func() { close(writer.gate) })
			defer release()
			done := make(chan error, 1)
			go func() { done <- l.HandlePipe(ctx, NetPipe(writer), PipeHint{}) }()
			<-writer.entered
			cancel()
			checkPendingEmpty(t, l)
			release()
			if err := <-done; !errors.Is(err, want) || calls != 1 {
				t.Fatalf("HandlePipe returned %v, want %v after one host call, got %d", err, want, calls)
			}
		})
	}
}

// HS-02a. This gate is before fallback commits, while the attachment still
// owns the carrier. The caller's cancellation wins without invoking the host.
func TestFallbackCancellationBeforeCommit(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	l := takeoverEnv(t, 0, func(context.Context, *Takeover) { t.Error("cancelled fallback invoked") })
	c := &takeoverAdmissionCarrier{newCountingCarrier(), cancel}
	if err := l.HandlePipe(ctx, PipeIO{R: c, W: c}, PipeHint{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("setup returned %v, want context.Canceled", err)
	}
	c.checkOnce(t)
	checkPendingEmpty(t, l)
}

func TestAcceptReleasesBootstrapSlotBeforeLaneAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cc, sc := mpConfig(), mpConfig()
		cc.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		sc.Runtime.ClockDomain = cc.Runtime.ClockDomain
		l := mustNewListener(&ListenerConfig{Config: sc, Limits: ListenerLimits{MaxPending: 1}})
		defer func() { _ = l.Close() }()
		a, b := net.Pipe()
		bootstrap := &requestHalf{Conn: b}
		// The adapter retains its request reference even after HandlePipe
		// returns. Slot release must occur while this reference is live.
		defer bootstrap.tail.Finish()
		source := netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, 1}), 1)
		hint := PipeHint{Source: source}
		setup := make(chan error, 1)
		go func() { setup <- l.HandlePipe(t.Context(), NetPipe(bootstrap), hint) }()
		client, err := Start(t.Context(), NetPipe(a), RoleClient, cc)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			client.Abort(0, "")
			_ = a.Close()
			<-client.Done()
		}()
		server, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			server.Abort(0, "")
			_ = b.Close()
			<-server.Done()
		}()

		l.pmu.Lock()
		total, perSource := l.pending.Total(), l.pending.Held(l.sourceKey(source))
		l.pmu.Unlock()
		if total != 0 || perSource != 0 {
			t.Fatalf("Accept left %d global and %d source pending slots", total, perSource)
		}
		key := new(int)
		var laneKey [16]byte
		server.locked(func() { server.s.SetCarrierConn(0, key); laneKey, _ = server.s.LaneKey() })
		u, v := net.Pipe()
		defer func() { _ = u.Close() }()
		r := &notifiedLane{Conn: v, session: server, key: key, taken: make(chan struct{})}
		result := make(chan error, 1)
		go func() { result <- l.HandlePipe(t.Context(), PipeIO{R: r}, hint) }()
		body := wire.AppendPipeLane(nil, laneKey[:], 0, 1)
		if _, err := u.Write(append(varint.AppendVarint(nil, uint64(len(body))), body...)); err != nil {
			t.Fatal(err)
		}
		if err := <-result; err != nil {
			t.Fatalf("lane immediately after Accept: %v", err)
		}
		<-r.taken
		if err := <-setup; err != nil {
			t.Fatal(err)
		}
	})
}

func TestListenerDefaultAcceptBacklog(t *testing.T) {
	l := mustNewListener(nil)
	defer func() { _ = l.Close() }()
	if got := cap(l.accept); got != 1024 {
		t.Fatalf("default Accept backlog = %d, want 1024", got)
	}
}

// Publishers blocked on the pending-slot lock hold no listener or session
// lock, so another bootstrap and the session's reader and writer proceed. A
// Close in that gap returns the reserved queue place and aborts the session
// that no one can accept.
func TestBootstrapPublicationCloseReturnsReservation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
		var abandoned atomic.Int32
		l := mustNewListener(&ListenerConfig{Config: cfg, Backlog: 2, OnAbandon: func(CarrierIdentity, error) { abandoned.Add(1) }})
		defer func() { _ = l.Close() }()
		var done [2]chan error
		var arrivals [2]*Arrival
		var clients []*Conn
		for i := range arrivals {
			a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
			if err != nil {
				t.Fatal(err)
			}
			arrivals[i], done[i] = a, make(chan error, 1)
		}
		l.pmu.Lock()
		release := sync.OnceFunc(l.pmu.Unlock)
		defer release()
		for i := range arrivals {
			x, y := net.Pipe()
			go func() { done[i] <- arrivals[i].HandlePipe(t.Context(), NetPipe(y), PipeHint{}) }()
			c, err := Start(t.Context(), NetPipe(x), RoleClient, cfg)
			if err != nil {
				t.Fatal(err)
			}
			clients = append(clients, c)
		}
		defer func() {
			for _, c := range clients {
				c.Abort(0, "")
			}
		}()
		// Both publications reserved a place while the slot lock is held.
		awaitPublishersBlockedOnSlots(t, l, 2)
		sessions := l.registry.snapshot(true)
		if err := l.Close(); err != nil {
			t.Fatal(err)
		}
		release()
		for i := range done {
			if err := <-done[i]; err != nil {
				t.Fatalf("published bootstrap %d returned %v", i, err)
			}
		}
		for _, c := range sessions {
			<-c.Done()
		}
		l.mu.Lock()
		held, queued := l.queueHeld, len(l.accept)
		l.mu.Unlock()
		if held != 0 || queued != 0 || abandoned.Load() != 2 {
			t.Fatalf("reserved %d places and queued %d sessions after Close, abandoned %d", held, queued, abandoned.Load())
		}
		synctest.Wait()
		checkPendingEmpty(t, l)
		if _, err := l.Accept(t.Context()); !errors.Is(err, net.ErrClosed) {
			t.Fatalf("Accept after Close = %v", err)
		}
	})
}

// A reserved place counts against the backlog: with the slots still held,
// the next bootstrap is refused after its parameters, without waiting for
// the slot lock, and the reserved session is accepted once they are free.
func TestBootstrapReservationCountsAgainstBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
		l := mustNewListener(&ListenerConfig{Config: cfg, Backlog: 1})
		defer func() { _ = l.Close() }()
		var arrivals [2]*Arrival
		for i := range arrivals {
			a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
			if err != nil {
				t.Fatal(err)
			}
			arrivals[i] = a
		}
		l.pmu.Lock()
		release := sync.OnceFunc(l.pmu.Unlock)
		defer release()
		first := make(chan error, 1)
		x, y := net.Pipe()
		go func() { first <- arrivals[0].HandlePipe(t.Context(), NetPipe(y), PipeHint{}) }()
		kept, err := Start(t.Context(), NetPipe(x), RoleClient, cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer kept.Abort(0, "")
		awaitPublishersBlockedOnSlots(t, l, 1)

		second := make(chan error, 1)
		x2, y2 := net.Pipe()
		go func() { second <- arrivals[1].HandlePipe(t.Context(), NetPipe(y2), PipeHint{}) }()
		gate := newRefusalGate(x2)
		refused, err := Start(t.Context(), NetPipe(gate), RoleClient, cfg)
		if err != nil {
			t.Fatal(err) // the parameters come first
		}
		gate.release()
		if e := <-second; !errors.Is(e, errRefused) {
			t.Fatalf("second bootstrap returned %v, want a refusal", e)
		}
		<-refused.Done()
		_ = x2.Close()
		if err := refused.Wait(); err == nil {
			t.Fatal("a bootstrap beyond the reserved queue ended without a refusal")
		}
		release()
		if err := <-first; err != nil {
			t.Fatalf("reserved bootstrap returned %v", err)
		}
		server, err := l.Accept(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		defer server.Abort(0, "")
		// The refused carrier's slot is also free once its refusal is
		// flushed (see TestRefusedBootstrapReleasesSlotInBoundedTime).
		time.Sleep(refusalSlotBound)
		synctest.Wait()
		checkPendingEmpty(t, l)
	})
}

// refusalSlotBound bounds how long a refused bootstrap keeps its pending slot
// on the controlled clock: CONNECTION_CLOSE gets core.CloseLimit to be
// written, then the carrier lingers up to carrierio.MaxLinger before it is
// closed, whatever the peer does.
const refusalSlotBound = time.Second + 2*time.Second + time.Second // CloseLimit, MaxLinger, margin

// refusalGate is the client end of a bootstrap the listener refuses after
// its parameters. The product does not order Client's return against the
// refusal: the listener decides it once the client's parameters arrive, and
// its writer may still be holding its own parameters then, so both can go
// out in one record, which the client processes at once, and Client returns
// the refusal; otherwise Client returns the session, which then ends with
// it. The gate fixes the second order: the client's first write waits until
// the listener's first record has been read, so that record is out before
// the listener can decide, and every later read waits for release (or
// Close), so Client resumes before the refusal is processed.
type refusalGate struct {
	net.Conn
	seen    chan struct{} // the listener's first record was read
	held    chan struct{}
	closed  chan struct{}
	in      []byte // read from the carrier, not yet handed out
	out     []byte // the listener's first record, handed out first
	opened  bool
	once    sync.Once
	relOnce sync.Once
}

func newRefusalGate(c net.Conn) *refusalGate {
	return &refusalGate{Conn: c, seen: make(chan struct{}), held: make(chan struct{}), closed: make(chan struct{})}
}

func (g *refusalGate) release() { g.relOnce.Do(func() { close(g.held) }) }

// record reads the first varint-length-prefixed record of the carrier.
func (g *refusalGate) record() error {
	for {
		if v, n := varint.ConsumeVarint(g.in); n > 0 && len(g.in) >= n+int(v) {
			g.out, g.in = g.in[:n+int(v)], g.in[n+int(v):]
			return nil
		}
		var b [512]byte
		n, err := g.Conn.Read(b[:])
		g.in = append(g.in, b[:n]...)
		if err != nil {
			return err
		}
	}
}

func (g *refusalGate) Read(b []byte) (int, error) {
	if !g.opened {
		g.opened = true
		err := g.record()
		close(g.seen)
		if err != nil {
			return 0, err
		}
	}
	if len(g.out) == 0 {
		select {
		case <-g.held:
		case <-g.closed:
			return 0, net.ErrClosed
		}
		if len(g.in) > 0 {
			n := copy(b, g.in)
			g.in = g.in[n:]
			return n, nil
		}
		return g.Conn.Read(b)
	}
	n := copy(b, g.out)
	g.out = g.out[n:]
	return n, nil
}

func (g *refusalGate) Write(b []byte) (int, error) {
	select {
	case <-g.seen:
	case <-g.closed:
		return 0, net.ErrClosed
	}
	return g.Conn.Write(b)
}

func (g *refusalGate) Close() error {
	g.once.Do(func() { close(g.closed) })
	return g.Conn.Close()
}

// A bootstrap refused at the backlog keeps its pending slot only while its
// refusal is flushed. The listener then closes the carrier itself within a
// bound, so a peer that never closes, or never reads, cannot hold slots
// against MaxPending or MaxPendingPerSource.
func TestRefusedBootstrapReleasesSlotInBoundedTime(t *testing.T) {
	for _, mode := range []string{"peer never closes", "peer never reads"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
				l := mustNewListener(&ListenerConfig{Config: cfg, Backlog: 1})
				defer func() { _ = l.Close() }()
				var clients []*Conn
				var gate *refusalGate
				defer func() {
					gate.release() // the carrier's close reaches the peer
					for _, c := range clients {
						c.Abort(0, "")
					}
				}()
				for i := range 2 {
					a, err := l.Adapter().Arrive(netip.AddrPort{}, netip.AddrPort{})
					if err != nil {
						t.Fatal(err)
					}
					x, y := net.Pipe()
					var peer net.Conn
					switch {
					case i == 0:
						peer = x
					case mode == "peer never closes": // the refused one reads the parameters only
						gate = newRefusalGate(x)
						peer = noCloseConn{gate}
					default:
						gate = newRefusalGate(x)
						peer = gate
					}
					done := make(chan error, 1)
					go func() { done <- a.HandlePipe(t.Context(), NetPipe(y), PipeHint{}) }()
					c, err := Start(t.Context(), NetPipe(peer), RoleClient, cfg)
					if err != nil {
						t.Fatal(err)
					}
					if i == 1 && mode == "peer never closes" {
						gate.release() // it reads the refusal, and never closes
					}
					clients = append(clients, c)
					if e := <-done; (i == 1) != errors.Is(e, errRefused) {
						t.Fatalf("bootstrap %d returned %v", i, e)
					}
				}
				server, err := l.Accept(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				defer server.Abort(0, "")
				l.pmu.Lock()
				held := l.pending.Total()
				l.pmu.Unlock()
				if held != 1 {
					t.Fatalf("pending while the refusal is flushed: %d, want the refused carrier's", held)
				}
				time.Sleep(refusalSlotBound)
				synctest.Wait()
				checkPendingEmpty(t, l)
			})
		})
	}
}

// noCloseConn is a peer that never closes its end.
type noCloseConn struct{ net.Conn }

func (noCloseConn) Close() error      { return nil }
func (noCloseConn) CloseWrite() error { return nil }
