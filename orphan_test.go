package zmux

import (
	"errors"
	"io"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
	"weak"

	"github.com/djylb/timeshim"
)

// A stream handle collected unclosed inside a synctest bubble is queued
// by the runtime's cleanup, which runs outside the bubble and touches no
// channel or timer of the session; the session releases it within
// orphanSweep without other activity, and the peer's stream ends.
func TestOrphanReleasedInBubble(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, server := bubblePair(t, orphanConfig)
		st, peer := openTestStream(t, client, server)
		synctest.Wait()
		runtime.KeepAlive(st)
		waitForOrphan(t, client)
		read := make(chan error, 1)
		go func() {
			buf := make([]byte, 16)
			for {
				if _, err := peer.Read(buf); err != nil {
					read <- err
					return
				}
			}
		}()
		time.Sleep(orphanSweep)
		synctest.Wait()
		if client.handles != 0 {
			t.Fatalf("%d handles unreleased after the sweep", client.handles)
		}
		select {
		case err := <-read:
			var se *StreamError
			if !errors.As(err, &se) || se.ErrorCode != StreamCancelled {
				t.Fatalf("the read ended with %v, want a reset with StreamCancelled", err)
			}
		default:
			t.Fatal("the peer's stream did not end")
		}
	})
}

func orphanConfig() *Config {
	return &Config{ClockDomain: NewClockDomain(timeshim.Real), Liveness: Liveness{KeepAlivePeriod: -1}, MaxIdleTimeout: -1}
}

func TestReleasedStreamsSkipOrphans(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, server := bubblePair(t, orphanConfig)
		// Keep every wrapper alive until both drivers are idle. Otherwise
		// later stream operations could drain the very queue we test.
		streams := make([][2]*Stream, 10_000)
		for i := range streams {
			cs, ss := openTestStream(t, client, server)
			if err := cs.Close(); err != nil {
				t.Fatal(err)
			}
			if b, err := io.ReadAll(ss); err != nil || string(b) != "a" {
				t.Fatalf("stream %d request %q: %v", i, b, err)
			}
			if _, err := ss.Write([]byte("b")); err != nil {
				t.Fatal(err)
			}
			if err := ss.Close(); err != nil {
				t.Fatal(err)
			}
			if b, err := io.ReadAll(cs); err != nil || string(b) != "b" {
				t.Fatalf("stream %d reply %q: %v", i, b, err)
			}
			streams[i] = [2]*Stream{cs, ss}
		}
		synctest.Wait()
		first, peer := weak.Make(streams[0][0].h), weak.Make(streams[0][1].h)
		runtime.KeepAlive(streams)
		checkReleasedHandles(t, client, server)
		// A pending cleanup would still retain its argument even if the
		// runtime had not yet pushed it onto the orphan queue.
		if first.Value() != nil || peer.Value() != nil {
			t.Error("first stream's handles still reachable")
		}
	})
}

func checkReleasedHandles(t *testing.T, conns ...*Conn) {
	t.Helper()
	for range 4 {
		runtime.GC()
	}
	// The drivers are idle after synctest.Wait. Driving either session
	// here would drain its orphan queue before we could count it.
	for i, c := range conns {
		n := 0
		for h := c.orphans.head.Load(); h != nil; h = h.orphanNext {
			n++
		}
		if n != 0 || c.handles != 0 {
			t.Errorf("endpoint %d: %d orphans, %d handles", i, n, c.handles)
		}
	}
}

func TestReleasedUniStreamsSkipOrphans(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, server := bubblePair(t, orphanConfig)
		send, err := client.OpenUniStream()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := send.Write([]byte("x")); err != nil {
			t.Fatal(err)
		}
		if err := send.Close(); err != nil {
			t.Fatal(err)
		}
		recv, err := server.AcceptUniStream(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		recv.Reject()
		recv.Reject()
		synctest.Wait()
		runtime.KeepAlive(send)
		runtime.KeepAlive(recv)
		checkReleasedHandles(t, client, server)
	})
}

// waitForOrphan observes the runtime cleanup without driving the session.
func waitForOrphan(t *testing.T, c *Conn) {
	t.Helper()
	for i := 0; c.orphans.head.Load() == nil; i++ {
		if i == 1000 {
			t.Fatal("the handle was not collected")
		}
		runtime.GC()
		runtime.Gosched()
	}
}

func TestOrphanHalfClosed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, server := bubblePair(t, orphanConfig)
		cs, ss := openTestStream(t, client, server)
		if err := cs.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadAll(ss); err != nil {
			t.Fatal(err)
		}
		// Only the client's reader and the server's writer remain.
		synctest.Wait()
		if client.handles != 1 || server.handles != 1 {
			t.Fatalf("half-closed handles: client %d, server %d", client.handles, server.handles)
		}
		runtime.KeepAlive(cs)
		runtime.KeepAlive(ss)
		waitForOrphan(t, client)
		waitForOrphan(t, server)
		time.Sleep(orphanSweep)
		synctest.Wait()
		checkReleasedHandles(t, client, server)
	})
}

func TestSpliceReleasedStreamsSkipOrphans(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		client, in := bubblePair(t, orphanConfig)
		out, server := bubblePair(t, orphanConfig)
		cs, source := openTestStream(t, client, in)
		target, err := out.OpenStream()
		if err != nil {
			t.Fatal(err)
		}
		relay, err := StartSplice(t.Context(), source, target, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer relay.Abort(0)
		ss, err := server.AcceptStream(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		// Only the relay owns source and target while forwarding.
		synctest.Wait()
		runtime.GC()
		readSpliceTest(t, ss, "a")
		result := finishSpliceTest(t, cs, ss, relay)
		if result.AtoB.End.Kind != SpliceFinished || result.BtoA.End.Kind != SpliceFinished {
			t.Fatalf("splice ended early: %+v", result)
		}
		synctest.Wait()
		checkReleasedHandles(t, in, out)
	})
}
