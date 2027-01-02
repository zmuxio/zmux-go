package zmux

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/leakcheck"
)

// TestNestedSession runs a session over a stream of another session.
func TestNestedSession(t *testing.T) {
	leakcheck.Check(t)
	a, b := tcpPair(t)
	oc, os := pair(t, a, b, nil, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	type res struct {
		c   *Conn
		err error
	}
	srv := make(chan res, 1)
	go func() {
		st, err := os.AcceptBi(ctx)
		if err != nil {
			srv <- res{nil, err}
			return
		}
		if !st.PipeCarrier() {
			srv <- res{nil, errors.New("no PIPE_CARRIER")}
			return
		}
		c, err := Start(ctx, StreamPipe(st), RoleServer, nil)
		srv <- res{c, err}
	}()
	p, err := oc.OpenPipeStream(ctx, &PipeStreamOptions{Info: []byte("info"), TLVs: []TLV{{Type: 0x1001, Value: []byte("route")}}})
	if err != nil {
		t.Fatal(err)
	}
	nc, err := Start(ctx, p, RoleClient, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := <-srv
	if r.err != nil {
		t.Fatal(r.err)
	}
	ns := r.c
	defer func() {
		_ = nc.Close()
		_ = ns.Close()
		waitDone(t, nc)
		waitDone(t, ns)
	}()
	msg := make([]byte, 8<<20) // the outer stream references the nested blocks
	_, _ = rand.Read(msg)
	go func() {
		s, err := ns.AcceptBi(ctx)
		if err != nil {
			return
		}
		_, _ = io.Copy(s, s)
		_ = s.Close()
	}()
	s, err := nc.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = s.Write(msg); _ = s.Close() }()
	got, err := io.ReadAll(s)
	if err != nil || !bytes.Equal(got, msg) {
		t.Fatalf("nested echo: %d bytes, %v", len(got), err)
	}
}

func TestNestingLoopRefused(t *testing.T) {
	a, b := new(Conn), new(Conn)
	if _, err := nestPipe(a, outerRef{b}); err != nil {
		t.Fatal(err)
	}
	if _, err := nestPipe(b, outerRef{a}); !errors.Is(err, errNestingLoop) {
		t.Fatalf("loop accepted: %v", err)
	}
	forgetNesting(a)
	if _, err := nestPipe(b, outerRef{a}); err != nil {
		t.Fatal(err)
	}
	forgetNesting(b)
}

// TestNestEdgeDropAfterClose: an edge dropped after its session forgot
// every edge (the session closed while a join or a retired pipe still held
// one), or dropped twice, changes nothing and does not panic; the other
// edges of a live session keep counting.
func TestNestEdgeDropAfterClose(t *testing.T) {
	a, b := new(Conn), new(Conn)
	e1, _ := nestPipe(a, outerRef{b})
	e2, _ := nestPipe(a, outerRef{b})
	e1.drop()
	e1.drop() // a second drop of one edge leaves the other's count
	if _, err := nestPipe(b, outerRef{a}); !errors.Is(err, errNestingLoop) {
		t.Fatal("a double drop released another holder's edge")
	}
	forgetNesting(a) // the session closed
	e2.drop()        // the late exit of a join or a retired pipe
	var none *nestEdge
	none.drop()
	if _, err := nestPipe(b, outerRef{a}); err != nil {
		t.Fatal(err)
	}
	forgetNesting(b)
}

// Nested lanes take at most half of the outer peer's bidirectional
// streams and never credit an application opener waits for.
func TestNestedLaneCredit(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		scfg := mpConfig()
		scfg.MaxIncomingStreams = 4
		e := newMemMPEnv(t, mpConfig(), scfg)
		e.addPipe(t, PipeOptions{}) // lanes pay off: the outer session has two pipes
		c := e.client
		var lanes []*Stream
		for {
			s, ok := c.openNestedLane()
			if !ok {
				break
			}
			lanes = append(lanes, s)
		}
		if len(lanes) != 2 {
			t.Fatalf("%d nested lanes, want 2 (half of 4)", len(lanes))
		}
		_ = newLaneStream(lanes[0], c).Close()
		// Use the remaining credit, then wait as an application opener.
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var app []*Stream
		for {
			s, err := c.TryOpenBi()
			if err != nil {
				break
			}
			app = append(app, s)
		}
		opened := make(chan *Stream, 1)
		go func() {
			s, _ := c.OpenBi(ctx)
			opened <- s
		}()
		synctest.Wait()
		var waiting bool
		c.peek(func() { waiting = c.s.OpenersWaiting(true) })
		if !waiting {
			t.Fatal("stream opener did not park on credit")
		}
		if s, ok := c.openNestedLane(); ok {
			t.Fatalf("a nested lane took credit an opener waits for: %v", s)
		}
		cancel()
		<-opened
		runtime.KeepAlive(lanes)
		runtime.KeepAlive(app)
	})
}

// TestStreamPipeLocalOpen wraps a locally opened stream that carries
// OPEN_INFO and PIPE_CARRIER; the peer sees the preamble and runs the
// nested session over the stream.
func TestStreamPipeLocalOpen(t *testing.T) {
	leakcheck.Check(t)
	a, b := tcpPair(t)
	oc, os := pair(t, a, b, nil, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	type res struct {
		err  error
		c    *Conn
		info []byte
	}
	srv := make(chan res, 1)
	go func() {
		st, err := os.AcceptBi(ctx)
		if err != nil {
			srv <- res{err: err}
			return
		}
		c, err := Start(ctx, StreamPipe(st), RoleServer, nil)
		srv <- res{c: c, info: st.Preamble(), err: err}
	}()
	s, err := oc.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetPreamble([]byte("route=/x")); err != nil {
		t.Fatal(err)
	}
	if err := s.SetPipeCarrier(); err != nil {
		t.Fatal(err)
	}
	nc, err := Start(ctx, StreamPipe(s), RoleClient, nil)
	if err != nil {
		t.Fatal(err)
	}
	r := <-srv
	if r.err != nil {
		t.Fatal(r.err)
	}
	defer func() {
		_ = nc.Close()
		_ = r.c.Close()
		waitDone(t, nc)
		waitDone(t, r.c)
	}()
	if string(r.info) != "route=/x" {
		t.Fatalf("OPEN_INFO = %q", r.info)
	}
	go func() {
		st, err := r.c.AcceptBi(ctx)
		if err != nil {
			return
		}
		_, _ = io.Copy(st, st)
		_ = st.Close()
	}()
	ns, err := nc.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	go func() { _, _ = ns.Write([]byte("ping")); _ = ns.Close() }()
	if got, err := io.ReadAll(ns); err != nil || string(got) != "ping" {
		t.Fatalf("nested echo: %q, %v", got, err)
	}
}

// TestPreamblePriority reads the PRIORITY the opener sent in the preamble.
func TestPreamblePriority(t *testing.T) {
	leakcheck.Check(t)
	a, b := tcpPair(t)
	oc, os := pair(t, a, b, nil, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	s, err := oc.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetPeerPriority(UrgencyHighest, true); err != nil {
		t.Fatal(err)
	}
	_, _ = s.Write([]byte("x"))
	r, err := os.AcceptBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if u, inc, ok := r.PreamblePriority(); !ok || u != UrgencyHighest || !inc {
		t.Fatalf("PreamblePriority = %v %v %v", u, inc, ok)
	}
	s2, err := oc.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = s2.Write([]byte("y"))
	r2, err := os.AcceptBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, ok := r2.PreamblePriority(); ok {
		t.Fatal("PRIORITY reported for a stream that sent none")
	}
}

// An edge dropped after its session's edges were forgotten leaves the
// edges recorded since alone.
func TestNestEdgeStaleDropAfterForget(t *testing.T) {
	n, o := &Conn{}, &Conn{}
	stale, err := nestPipe(n, outerRef{o})
	if err != nil {
		t.Fatal(err)
	}
	forgetNesting(n)
	live, err := nestPipe(n, outerRef{o})
	if err != nil {
		t.Fatal(err)
	}
	stale.drop()
	nesting.mu.Lock()
	out := nesting.edges[n]
	got := 0
	if out != nil {
		got = out.n[o]
	}
	nesting.mu.Unlock()
	if got != 1 {
		t.Fatalf("edges n -> o after a stale drop: %d, want 1", got)
	}
	live.drop()
	nesting.mu.Lock()
	_, left := nesting.edges[n]
	nesting.mu.Unlock()
	if left {
		t.Fatal("edges remain after the last drop")
	}
}

func TestNestedLaneGrowth(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := mpConfig()
		cfg.MaxIncomingStreams = 1
		e := newMemMPEnv(t, mpConfig(), cfg)
		e.addPipe(t, PipeOptions{})
		c := e.client
		if _, ok := c.openNestedLane(); ok {
			t.Fatal("took the sole application slot")
		}
		if err := e.server.Tuning().RaiseIncomingStreams(16, 0); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		start := make(chan struct{})
		results := make(chan io.WriteCloser, 16)
		for range 2 {
			w := &stPipeW{read: &stPipeR{outer: c}}
			go func() {
				<-start
				for range 8 {
					lane, _ := w.OpenLane(t.Context())
					results <- lane
				}
			}()
		}
		close(start)
		var lanes []io.WriteCloser
		for range 16 {
			if lane := <-results; lane != nil {
				lanes = append(lanes, lane)
			}
		}
		if len(lanes) != 8 {
			t.Fatalf("opened %d lanes, want 8", len(lanes))
		}
		var app []*Stream
		for range 8 {
			s, err := c.TryOpenBi()
			if err != nil {
				t.Fatal(err)
			}
			app = append(app, s)
		}
		for _, lane := range lanes {
			_ = lane.Close()
			_ = lane.Close()
		}
		c.peek(func() {
			if c.nestedLanes != 0 {
				t.Errorf("lanes after close = %d", c.nestedLanes)
			}
		})
		runtime.KeepAlive(app)
	})
}

func TestNestedLaneCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		e.addPipe(t, PipeOptions{})
		w := &stPipeW{read: &stPipeR{outer: e.client}}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		lane, err := w.OpenLane(ctx)
		if lane != nil {
			_ = lane.Close()
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled open = %v", err)
		}
	})
}
