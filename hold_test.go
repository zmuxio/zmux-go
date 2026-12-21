package zmux

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

func pipeStatsOf(t *testing.T, c *Conn, id PipeID) PipeStats {
	t.Helper()
	for _, ps := range c.Observation().PipeStats() {
		if ps.PipeID == id {
			return ps
		}
	}
	t.Fatalf("no pipe %d", id)
	return PipeStats{}
}

func waitHoldEvent(t *testing.T, c *Conn, id PipeID, held bool) Event {
	t.Helper()
	for {
		ev, err := c.NextEvent(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if ev.Kind == EventPipeHold && ev.PipeID == id && ev.Held == held {
			return ev
		}
	}
}

// H-7, H-1, H-4 end to end: a pipe joined held carries no traffic either
// way while streams flow on the bootstrap pipe; the holder's release makes
// it usable at both ends, and only the holder can release.
func TestHeldJoinEndToEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		p := e.addPipe(t, PipeOptions{Hold: true})
		if ev := waitHoldEvent(t, e.server, p.ID(), true); ev.HeldBy != HoldPeer {
			t.Fatalf("server event held by %v", ev.HeldBy)
		}
		if cs := pipeStatsOf(t, e.client, p.ID()); !cs.Held || cs.HeldBy != HoldLocal {
			t.Fatalf("client stats held %v by %v", cs.Held, cs.HeldBy)
		}
		if v, err := e.server.Membership().Capacity(); err != nil || v.Held != 1 {
			t.Fatalf("server capacity held %d: %v", v.Held, err)
		}
		// The peer cannot release the client's hold.
		sp, ok := e.server.Pipe(p.ID())
		if !ok {
			t.Fatal("server has no pipe")
		}
		if err := sp.Update(PipeUpdate{Hold: Set(false)}); err != nil {
			t.Fatal(err)
		}
		if ss := pipeStatsOf(t, e.server, p.ID()); !ss.Held {
			t.Fatal("the receiver released the peer's hold")
		}
		before := pipeStatsOf(t, e.client, p.ID())
		for range 4 {
			st, err := e.client.OpenBi(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.Write(make([]byte, 64<<10)); err != nil {
				t.Fatal(err)
			}
			_ = st.Close()
			ss, err := e.server.AcceptBi(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if n, err := io.Copy(io.Discard, ss); err != nil || n != 64<<10 {
				t.Fatalf("read %d: %v", n, err)
			}
		}
		time.Sleep(3 * time.Second) // idle: the held pipe is still probed
		synctest.Wait()
		after := pipeStatsOf(t, e.client, p.ID())
		if after.BytesSent == before.BytesSent {
			t.Fatal("the held pipe was not probed")
		}
		for _, c := range []*Conn{e.client, e.server} {
			if n := c.Stats().HeldArrivals; n != 0 {
				t.Fatalf("%d frames outside S1a arrived on the held pipe", n)
			}
		}
		if err := p.Update(PipeUpdate{Hold: Set(false)}); err != nil {
			t.Fatal(err)
		}
		waitHoldEvent(t, e.server, p.ID(), false)
		if p.Options().Hold {
			t.Fatal("options still say held")
		}
	})
}

func waitEvent(t *testing.T, c *Conn, kind EventKind, id PipeID) Event {
	t.Helper()
	for {
		ev, err := c.NextEvent(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if ev.Kind == kind && ev.PipeID == id {
			return ev
		}
	}
}

// WaitHeld end to end: a hold set at run time and a join held from its
// Hello both settle, reported by PipeStats.HoldSettled and one
// EventPipeHoldSettled; a pipe this end does not hold is ErrPipeNotHeld,
// and the release clears the settled state.
func TestWaitHeldEndToEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		p := e.addPipe(t, PipeOptions{})
		if err := p.WaitHeld(t.Context()); !errors.Is(err, ErrPipeNotHeld) {
			t.Fatalf("not held: %v", err)
		}
		if err := p.Update(PipeUpdate{Hold: Set(true)}); err != nil {
			t.Fatal(err)
		}
		if err := p.WaitHeld(t.Context()); err != nil {
			t.Fatal(err)
		}
		if st := pipeStatsOf(t, e.client, p.ID()); !st.Held || !st.HoldSettled {
			t.Fatalf("stats held %v, settled %v", st.Held, st.HoldSettled)
		}
		if ev := waitEvent(t, e.client, EventPipeHoldSettled, p.ID()); !ev.Held || ev.HeldBy != HoldLocal {
			t.Fatalf("settled event held %v by %v", ev.Held, ev.HeldBy)
		}
		// The peer's view: held by the peer, nothing settled locally.
		if st := pipeStatsOf(t, e.server, p.ID()); !st.Held || st.HoldSettled {
			t.Fatalf("server stats held %v, settled %v", st.Held, st.HoldSettled)
		}
		if err := p.WaitHeld(t.Context()); err != nil {
			t.Fatalf("a settled hold: %v", err)
		}
		if err := p.Update(PipeUpdate{Hold: Set(false)}); err != nil {
			t.Fatal(err)
		}
		if st := pipeStatsOf(t, e.client, p.ID()); st.Held || st.HoldSettled {
			t.Fatalf("released: held %v, settled %v", st.Held, st.HoldSettled)
		}

		q := e.addPipe(t, PipeOptions{Hold: true})
		if err := q.WaitHeld(t.Context()); err != nil {
			t.Fatalf("held join: %v", err)
		}
		if st := pipeStatsOf(t, e.client, q.ID()); !st.HoldSettled {
			t.Fatal("held join not settled")
		}
	})
}

// A wait the peer cannot complete (the PIPE_STATUS stays unsent) ends with
// the context, leaving the hold; with the release (followed by a new hold)
// with ErrPipeNotHeld, and with the pipe's failure with ErrPipeGone.
func TestWaitHeldEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		p := e.addPipe(t, PipeOptions{})
		// Let the join writes finish before injecting the refusal. A
		// successful write completion restores carrier writability.
		synctest.Wait()
		e.client.locked(func() {
			for _, id := range []uint64{0, uint64(p.ID())} {
				e.client.s.SetWritable(id, 0, false, e.client.clk.now())
			}
		})
		if err := p.Update(PipeUpdate{Hold: Set(true)}); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
		defer cancel()
		if err := p.WaitHeld(ctx); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("canceled: %v", err)
		}
		if st := pipeStatsOf(t, e.client, p.ID()); !st.Held || st.HoldSettled {
			t.Fatalf("after cancellation: held %v, settled %v", st.Held, st.HoldSettled)
		}

		done := make(chan error, 1)
		go func() { done <- p.WaitHeld(t.Context()) }()
		synctest.Wait()
		if err := p.Update(PipeUpdate{Hold: Set(false)}); err != nil {
			t.Fatal(err)
		}
		if err := p.Update(PipeUpdate{Hold: Set(true)}); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, ErrPipeNotHeld) {
			t.Fatalf("released and held again: %v", err)
		}

		go func() { done <- p.WaitHeld(t.Context()) }()
		synctest.Wait()
		if err := p.Abort(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; !errors.Is(err, ErrPipeGone) {
			t.Fatalf("aborted: %v", err)
		}
	})
}

// checkRTTAge checks a pipe's latest RTT sample, then that its age grows
// with the session clock while no new sample arrives.
func checkRTTAge(t *testing.T, c *Conn, id PipeID, floor time.Duration) {
	t.Helper()
	time.Sleep(time.Second) // the exchanges that followed the sample end
	synctest.Wait()
	st := pipeStatsOf(t, c, id)
	if !st.HasRTT || st.LatestRTT < floor || st.SinceLastRTT <= 0 {
		t.Fatalf("pipe %d: latest RTT %v (source %q), age %v", id, st.LatestRTT, st.RTTSource, st.SinceLastRTT)
	}
	time.Sleep(100 * time.Millisecond)
	later := pipeStatsOf(t, c, id)
	if later.LatestRTT != st.LatestRTT || later.SinceLastRTT != st.SinceLastRTT+100*time.Millisecond {
		t.Fatalf("pipe %d: sample %v aged %v, then %v aged %v 100 ms later", id, st.LatestRTT, st.SinceLastRTT, later.LatestRTT, later.SinceLastRTT)
	}
	if later.SinceLastRTT > later.AttachedFor && later.AttachedFor > 0 {
		t.Fatalf("pipe %d: sample older than the pipe", id)
	}
}

// PipeStats reports each pipe's latest RTT sample, its age on the session
// clock and the member owning the pipe (Conn.Membership().MemberOf), on a single pipe
// and under multipath, before and after another pipe joined.
func TestPipeStatsLatestRTT(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := net.Pipe()
		cfg := &Config{Runtime: RuntimeConfig{ClockDomain: NewClockDomain(timeshim.Real)}}
		c, _ := pair(t, newDelayConn(a, 10*time.Millisecond, 1e9, 1<<20), b, cfg, cfg)
		if _, err := c.Observation().Ping(t.Context()); err != nil {
			t.Fatal(err)
		}
		checkRTTAge(t, c, 0, 10*time.Millisecond)
	})
	synctest.Test(t, func(t *testing.T) {
		cc, sc := mpConfig(), mpConfig()
		cc.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		sc.Runtime.ClockDomain = cc.Runtime.ClockDomain
		// No periodic probes: the bootstrap pipe's first one falls anywhere
		// in the probe interval, and its answer probes the idle second pipe
		// as well, a new sample there.
		cc.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1}
		sc.Scheduling.Liveness = cc.Scheduling.Liveness
		e := newMemMPEnv(t, cc, sc)
		if st := pipeStatsOf(t, e.client, 0); !st.HasRTT && st.SinceLastRTT != 0 {
			t.Fatalf("no sample, age %v", st.SinceLastRTT)
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		nc, err := e.dial(ctx)
		if err != nil {
			t.Fatal(err)
		}
		p, err := e.client.AddPipe(ctx, NetPipe(newDelayConn(nc, 20*time.Millisecond, 1e9, 1<<20)), PipeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := p.WaitFirstRTT(ctx); err != nil {
			t.Fatal(err)
		}
		checkRTTAge(t, e.client, p.ID(), 20*time.Millisecond)
		st := pipeStatsOf(t, e.client, p.ID())
		if m, err := e.client.Membership().MemberOf(p.ID()); err == nil && st.MemberID != m || err != nil && st.MemberID != 0 {
			t.Fatalf("MemberID %v, MemberOf %v, %v", st.MemberID, m, err)
		}
	})
}
