package zmux

import (
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestCutCalls(t *testing.T) {
	// The two streams used for credit pressure stay open during replay.
	// A send and its application read are separate interruption points.
	for _, script := range []string{"disabled", "traffic", "peer", "together", "abort", "multi", "resume"} {
		steps := map[string]int{"traffic": 6, "peer": 2, "together": 2, "abort": 2, "multi": 4, "resume": 4}[script]
		if steps != 0 {
			full := &callTape{stop: -1}
			synctest.Test(t, func(t *testing.T) { cutCalls(t, script, steps, "record", full) })
			t.Logf("Go driver %s steps=%d", script, len(full.events))
			for n, event := range full.events {
				for _, mode := range []string{"reset", "local"} {
					t.Run(fmt.Sprintf("Go/%s/step=%d/pipe%d/from%d/read=%t/%s", script, n+1, event.pipe, event.from, event.read, mode), func(t *testing.T) {
						replay := &callTape{stop: n + 1}
						synctest.Test(t, func(t *testing.T) { cutCalls(t, script, steps, mode, replay) })
						if !slices.Equal(full.events[:n+1], replay.events) {
							t.Fatalf("prefix %v want %v", replay.events, full.events[:n+1])
						}
					})
				}
			}
		}
		for at := 0; at <= steps; at++ {
			for _, mode := range []string{"reset", "local"} {
				t.Run(fmt.Sprintf("Go/%s/step=%d/all/both/%s", script, at, mode), func(t *testing.T) {
					synctest.Test(t, func(t *testing.T) { cutCalls(t, script, at, mode, nil) })
				})
			}
		}
	}
}

// A driver tape starts after both stream credits are in use. Until
// that point a second open would succeed instead of waiting.
type callEvent struct {
	pipe, from int
	read       bool
}
type callTape struct {
	sync.Mutex
	events  []callEvent
	pending map[callEvent]chan struct{}
	stop    int
	active  bool
}

func (t *callTape) pass(e callEvent, closed <-chan struct{}) bool {
	if !t.active {
		return true
	}
	t.Lock()
	if t.pending == nil {
		t.pending = make(map[callEvent]chan struct{})
	}
	turn := make(chan struct{})
	t.pending[e] = turn
	t.Unlock()
	select {
	case <-turn:
		return true
	case <-closed:
		return false
	}
}

// Run one carrier operation at a time. Reads of queued bytes precede
// new writes, then the lower pipe and the client win simultaneous turns.
func (t *callTape) pump() {
	for {
		synctest.Wait()
		if t == nil || len(t.events) == t.stop {
			return
		}
		var pick callEvent
		var turn chan struct{}
		for _, read := range []bool{true, false} {
			for pipe := range 2 {
				for from := range 2 {
					e := callEvent{pipe, from, read}
					if turn == nil && t.pending[e] != nil {
						pick = e
						turn = t.pending[e]
					}
				}
			}
		}
		if turn == nil {
			return
		}
		t.events = append(t.events, pick)
		delete(t.pending, pick)
		close(turn)
	}
}

type callLink struct {
	net.Conn
	tape       *callTape
	pipe, side int
	closed     chan struct{}
}

func (l *callLink) Write(b []byte) (int, error) {
	if len(b) > 0 && !l.tape.pass(callEvent{l.pipe, l.side, false}, l.closed) {
		<-l.closed
		return 0, net.ErrClosed
	}
	return l.Conn.Write(b)
}
func (l *callLink) Read(b []byte) (int, error) {
	n, err := l.Conn.Read(b)
	if n > 0 && !l.tape.pass(callEvent{l.pipe, 1 - l.side, true}, l.closed) {
		<-l.closed
		return 0, net.ErrClosed
	}
	return n, err
}
func cutCalls(t *testing.T, script string, at int, mode string, tape *callTape) {
	t.Helper()
	cfg := bubbleConfig()
	cfg.Timeouts.MaxIdleTimeout = -1
	cfg.Timeouts.HandshakeTimeout = -1
	cfg.Scheduling.Liveness = Liveness{KeepAlivePeriod: -1, DeadTimeout: -1}
	cfg.MaxIncomingStreams, cfg.MaxIncomingUniStreams = 1, 1
	cfg.EnableDatagrams = true
	cfg.Datagram.SendQueue, cfg.Datagram.QueueDelay = 1, -1
	ctx := t.Context()
	var links []*stallConn
	link := func() (*stallConn, *stallConn) {
		a, b := net.Pipe()
		left, right := &stallConn{Conn: a, closed: make(chan struct{})}, &stallConn{Conn: b, closed: make(chan struct{})}
		if tape != nil {
			left.Conn = &callLink{a, tape, len(links) / 2, 0, left.closed}
			right.Conn = &callLink{b, tape, len(links) / 2, 1, right.closed}
		}
		links = append(links, left, right)
		return left, right
	}
	left, right := link()
	var c, s *Conn
	var listener *Listener
	mp := script == "multi" || script == "resume"
	if script != "disabled" {
		cfg.Multipath = mpConfig().Multipath
		cfg.Multipath.SteadyAttachments = 4
		cfg.Timeouts.JoinTimeout = 2 * time.Second
		if script == "resume" {
			cfg.Multipath.ResumeTimeout = 3 * time.Second
		}
		cfg.Timeouts.HandshakeTimeout = 2 * time.Second
		listener = mustNewListener(listenerFor(cfg))
		defer func() { _ = listener.Close() }()
		go func() { _ = listener.HandlePipe(ctx, NetPipe(right), PipeHint{}) }()
		var err error
		c, err = Start(ctx, NetPipe(left), RoleClient, cfg)
		if err != nil {
			t.Fatal(err)
		}
		s, err = listener.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer c.Abort(42, "")
		defer s.Abort(42, "")
	} else {
		c, s = pair(t, left, right, cfg, cfg)
	}
	stream, err := c.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stream.Write([]byte("live")); err != nil {
		t.Fatal(err)
	}
	incoming, err := s.AcceptBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = io.ReadFull(incoming, make([]byte, 4)); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	uni, err := c.OpenUni(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = uni.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	inUni, err := s.AcceptUni(ctx)
	if err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	if tape != nil {
		tape.active = true
	}
	var extra *Pipe
	var adding chan error
	for step := 1; step <= at; step++ {
		switch {
		case mp && step == 1:
			if script == "resume" {
				_ = left.Close()
				_ = right.Close()
				tape.pump()
			}
			x, y := link()
			go func() { _ = listener.HandlePipe(ctx, NetPipe(y), PipeHint{}) }()
			adding = make(chan error, 1)
			go func() { p, e := c.AddPipe(ctx, NetPipe(x), PipeOptions{}); extra = p; adding <- e }()
			tape.pump()
			if len(adding) > 0 || tape == nil || len(tape.events) != tape.stop {
				err = <-adding
				adding = nil
			}
		case mp && step == 4:
			if script == "multi" {
				err = extra.Close()
			} else {
				_, err = uni.Write([]byte{2})
			}
		default:
			op := step
			if mp {
				op--
			}
			switch op {
			case 1:
				_, err = stream.Write([]byte{2})
			case 2:
				_, err = io.ReadFull(incoming, make([]byte, 1))
			case 3:
				_, err = uni.Write([]byte{3})
			case 4:
				_, err = io.ReadFull(inUni, make([]byte, 2))
			case 5:
				err = c.TrySendDatagram([]byte{4}, DatagramSendOptions{})
			case 6:
				_, err = s.ReceiveDatagram(ctx)
			}
		}
		if err != nil {
			t.Fatal(err)
		}
		tape.pump()
		if tape != nil && len(tape.events) == tape.stop {
			break
		}
	}
	if mode == "record" {
		tape.active = false
	}
	if mode == "record" {
		for _, l := range links {
			_ = l.Close()
		}
		return
	}
	for _, carrier := range links {
		t.Cleanup(func() { _ = carrier.Close() })
		carrier.stall.Store(true)
	}
	type verdict struct {
		name string
		err  error
	}
	results := make(chan verdict, 11)
	go func() { _, err := c.OpenUni(ctx); results <- verdict{"openUni", err} }()
	go func() { _, err := s.AcceptBi(ctx); results <- verdict{"acceptBi", err} }()
	go func() { _, err := c.ReceiveDatagram(ctx); results <- verdict{"receiveDatagram", err} }()
	go func() { results <- verdict{"wait", c.Wait()} }()
	go func() { _, err := stream.Read(make([]byte, 1)); results <- verdict{"read", err} }()
	go func() { _, err := stream.Write(make([]byte, 8<<20)); results <- verdict{"write", err} }()
	go func() { _, err := c.OpenBi(ctx); results <- verdict{"openBi", err} }()
	go func() { _, err := s.AcceptUni(ctx); results <- verdict{"acceptUni", err} }()
	go func() {
		for {
			if _, err := s.NextEvent(ctx); err != nil {
				results <- verdict{"event", err}
				return
			}
		}
	}()
	if _, err = incoming.Write([]byte("reply")); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	if _, err = incoming.Write(make([]byte, 256<<10)); err != nil {
		t.Fatal(err)
	}
	go func() { results <- verdict{"flush", incoming.Flush()} }()
	synctest.Wait()
	if err = c.TrySendDatagram([]byte{1}, DatagramSendOptions{}); err != nil {
		t.Fatal(err)
	}
	for range links {
		synctest.Wait()
		if err = c.TrySendDatagram([]byte{1}, DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	go func() {
		// A Join already in flight can free one queue slot on the
		// replacement writer. Re-arm after that successful admission.
		for accepted := 0; ; accepted++ {
			e := c.SendDatagramWait(ctx, []byte{2}, DatagramSendOptions{})
			if e != nil || adding == nil || accepted >= 1 {
				results <- verdict{"sendDatagram", e}
				return
			}
		}
	}()
	synctest.Wait()
	if script == "disabled" {
		time.Sleep(time.Hour)
	}
	synctest.Wait()
	if len(results) != 0 {
		t.Fatalf("%s: returned early: %v", mode, <-results)
	}
	// The Join has its own deadline. Do not start it during the
	// hour-long disabled-timers probe.
	var joining chan error
	if listener != nil {
		u, v := net.Pipe()
		defer func() { _ = v.Close() }()
		joining = make(chan error, 1)
		go func() { _, e := c.AddPipe(ctx, NetPipe(u), PipeOptions{}); joining <- e }()
		synctest.Wait()
		if len(joining) != 0 {
			t.Fatalf("early join: %v", <-joining)
		}
	}
	start := time.Now()
	if mode == "reset" {
		for _, carrier := range links {
			_ = carrier.Close()
		}
	} else {
		// Close itself would wake the cohort, so enter it only after
		// verifying that all other calls have parked.
		var closing []chan error
		for i, end := range []*Conn{c, s} {
			if script == "abort" || script == "peer" && i == 0 || script != "peer" && script != "together" && i == 1 {
				end.Abort(42, "")
			} else {
				done := make(chan error, 1)
				closing = append(closing, done)
				go func() { done <- end.CloseWithError(42, "") }()
			}
		}
		synctest.Wait()
		for _, done := range closing {
			if len(done) != 0 {
				t.Fatal("early close")
			}
		}
		for _, done := range closing {
			// The close may give up the data that waits for credit.
			if e := <-done; e != nil && !errors.Is(e, ErrDrainIncomplete) {
				t.Fatal(e)
			}
		}
	}
	for _, end := range []*Conn{c, s} {
		err = end.Wait()
		if !cutReason(err, mode, script) {
			t.Fatalf("wait: %T %v", err, err)
		}
	}
	elapsed := time.Since(start)
	switch {
	case mode == "reset" && tape != nil && script == "resume":
		if elapsed < 3*time.Second || elapsed > 2*cfg.Timeouts.JoinTimeout+cfg.Multipath.ResumeTimeout {
			t.Fatal(elapsed)
		}
	case mode == "reset" && joining != nil && adding == nil:
		// A still-joining replacement delays last-pipe loss. Grace
		// starts when that Join fails and the session suspends.
		want := cfg.Timeouts.JoinTimeout
		if script == "resume" {
			want += cfg.Multipath.ResumeTimeout
		}
		if elapsed != want {
			t.Fatalf("last pipe loss after %s, want %s", elapsed, want)
		}
	case elapsed > closeLimit+3*time.Second:
		t.Fatal(elapsed)
	}
	if joining != nil {
		e := <-joining
		timedOut := mode == "reset" && errors.Is(e, ErrJoinTimeout)
		if !timedOut && !errors.Is(e, ErrPipeGone) && !cutReason(e, mode, script) {
			t.Fatalf("join: %T %v", e, e)
		}
	}
	if adding != nil {
		e := <-adding
		if e == nil {
			t.Fatal("incomplete Join succeeded")
		}
	}
	for range cap(results) {
		result := <-results
		if !cutReason(result.err, mode, script) {
			t.Fatalf("%s: %T %v", result.name, result.err, result.err)
		}
	}
}

func cutReason(e error, mode, script string) bool {
	if mode == "local" {
		_, ok := errors.AsType[*ApplicationError](e)
		return ok
	}
	if script == "resume" {
		_, ok := errors.AsType[*ResumeTimeoutError](e)
		return ok
	}
	_, ok := errors.AsType[*PipesLostError](e)
	return ok
}

func TestCutListener(t *testing.T) {
	for _, mode := range []string{"reset", "silent", "split"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				l := mustNewListener(&ListenerConfig{Config: bubbleConfig(), Limits: ListenerLimits{MaxPending: 1, HandshakeTimeout: 3 * time.Second, FirstRecordTimeout: 2 * time.Second}})
				defer func() { _ = l.Close() }()
				a, b := net.Pipe()
				defer func() { _ = b.Close() }()
				ioPipe, hint := NetPipe(a), PipeHint{}
				deadline := 2 * time.Second
				if mode == "split" {
					ioPipe = PipeIO{R: a}
					hint = PipeHint{Pair: "AQIDBAUGBwgJCgsMDQ4PEA", Uplink: true}
					deadline = 3 * time.Second
				}
				done := make(chan error, 1)
				go func() { done <- l.HandlePipe(t.Context(), ioPipe, hint) }()
				synctest.Wait()
				time.Sleep(deadline - time.Nanosecond)
				synctest.Wait()
				if len(done) != 0 {
					t.Fatalf("Go listener step=0 inbound %s: early %v", mode, <-done)
				}
				if mode == "reset" {
					_ = b.Close()
				} else {
					time.Sleep(time.Nanosecond)
				}
				synctest.Wait()
				if err := <-done; err == nil {
					t.Fatalf("Go listener step=0 inbound %s: accepted", mode)
				}
				synctest.Wait()
				l.pmu.Lock()
				held := l.pending.Total()
				l.pmu.Unlock()
				if held != 0 || l.Adapter().MemoryUsed() != 0 || (l.Stats().TimedOut == 1) != (mode != "reset") {
					t.Fatalf("Go listener step=0 inbound %s: %d held, %+v", mode, held, l.Stats())
				}
			})
		})
	}
}

// A join cannot share the hour-long disabled-deadline probe: it has a
// mandatory deadline. A close also wakes the other calls on entry.
func TestCutCallsJoin(t *testing.T) {
	for _, mode := range []string{"reset", "close", "abort"} {
		t.Run("Go/multi/step=join/all/both/"+mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := mpConfig()
				cfg.Timeouts.JoinTimeout = 2 * time.Second
				cfg.Runtime = bubbleConfig().Runtime
				l := mustNewListener(listenerFor(cfg))
				defer func() { _ = l.Close() }()
				ctx := t.Context()
				a, b := net.Pipe()
				left := &stallConn{Conn: a, closed: make(chan struct{})}
				go func() { _ = l.HandlePipe(ctx, NetPipe(b), PipeHint{}) }()
				c, err := Start(ctx, NetPipe(left), RoleClient, cfg)
				if err != nil {
					t.Fatal(err)
				}
				s, err := l.Accept(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer s.Abort(42, "")
				synctest.Wait()
				left.stall.Store(true)
				u, v := net.Pipe()
				defer func() { _ = v.Close() }()
				joining := make(chan error, 1)
				go func() { _, err := c.AddPipe(ctx, NetPipe(u), PipeOptions{}); joining <- err }()
				ended := make(chan error, 1)
				go func() { ended <- c.Wait() }()
				synctest.Wait()
				if len(joining)+len(ended) != 0 {
					t.Fatal("not pending")
				}
				switch mode {
				case "reset":
					_ = left.Close()
					time.Sleep(cfg.Timeouts.JoinTimeout - time.Nanosecond)
					synctest.Wait()
					if len(joining) != 0 {
						t.Fatal("early join timeout")
					}
					time.Sleep(time.Nanosecond)
				case "abort":
					c.Abort(42, "")
				case "close":
					done := make(chan error, 1)
					go func() { done <- c.CloseWithError(42, "") }()
					synctest.Wait()
					if len(done) != 0 {
						t.Fatal("close returned without handoff")
					}
					_ = left.Close()
					if err := <-done; err != nil {
						t.Fatal(err)
					}
				}
				end := <-ended
				e := <-joining
				_, lost := errors.AsType[*PipesLostError](end)
				_, closed := errors.AsType[*ApplicationError](end)
				if mode == "reset" && !lost || mode != "reset" && !closed {
					t.Fatal(end)
				}
				if mode == "reset" {
					if !errors.Is(e, ErrJoinTimeout) {
						t.Fatal(e)
					}
				} else if !errors.Is(e, end) && !errors.Is(e, ErrPipeGone) {
					t.Fatalf("join=%T %v end=%v", e, e, end)
				}
			})
		})
	}
}
