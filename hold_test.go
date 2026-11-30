package zmux

import (
	"io"
	"testing"
	"testing/synctest"
	"time"
)

func pipeStatsOf(t *testing.T, c *Conn, id PipeID) PipeStats {
	t.Helper()
	for _, ps := range c.PipeStats() {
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
		if v, err := e.server.Capacity(); err != nil || v.Held != 1 {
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
			st, err := e.client.OpenStreamSync(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.Write(make([]byte, 64<<10)); err != nil {
				t.Fatal(err)
			}
			_ = st.Close()
			ss, err := e.server.AcceptStream(t.Context())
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
			if n := c.ConnectionStats().HeldArrivals; n != 0 {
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
