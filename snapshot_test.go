package zmux

import (
	"context"
	"errors"
	"reflect"
	"runtime"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
)

// A snapshot holds what the single calls return, each connection once, and is
// complete after the end.
func TestSnapshot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		e.addPipe(t, PipeOptions{Label: "second"})
		exchange(t, e.client, e.server, 50_000)
		check := func(pipes int) {
			t.Helper()
			synctest.Wait() // no write or acknowledgement falls between the readings
			now := snapshotOf(e.client)
			if len(now.Pipes) != pipes || now.Session != e.client.Stats() || !now.At.Equal(now.Session.At) {
				t.Fatalf("%d pipes, session %+v", len(now.Pipes), now.Session)
			}
			for _, p := range now.Pipes {
				pipe, ok := e.client.Pipe(p.PipeID)
				if !ok {
					continue // an ended session gives no new handles
				}
				if one := pipe.Stats(); !p.At.Equal(now.At) || one != p {
					t.Fatalf("pipe %+v, alone %+v", p, one)
				}
			}
			seen := map[CarrierID]bool{}
			for _, x := range now.Carriers {
				if seen[x.CarrierID] || x.At.After(now.At) {
					t.Fatalf("carriers %+v", now.Carriers)
				}
				seen[x.CarrierID] = true
			}
		}
		check(2)
		_ = e.client.Close()
		waitDone(t, e.client)
		check(len(snapshotOf(e.client).Pipes))
		if s := snapshotOf(e.client); s.Session.EndedAt.IsZero() || s.Session.Send.BytesWritten != 50_000 {
			t.Fatalf("after the end %+v", s.Session)
		}
	})
}

// What was read through a dst is overwritten by its next use, and through
// another one never.
func TestSnapshotReuse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		p := e.addPipe(t, PipeOptions{Label: "second"})
		var a, b ConnSnapshot
		e.client.Snapshot(&a)
		e.client.Snapshot(&b)
		if len(a.Pipes) != 2 || len(a.Capacity.Members) != 2 {
			t.Fatalf("%d pipes, %d members", len(a.Pipes), len(a.Capacity.Members))
		}
		pipes, members, ids := a.Pipes, a.Capacity.Members, a.Capacity.Members[0].Pipes
		ids[0] = 99
		exchange(t, e.client, e.server, 50_000)
		if err := p.Abort(); err != nil {
			t.Fatal(err)
		}
		advance := time.Now().Add(time.Minute)
		for len(e.client.Pipes()) != 1 && time.Now().Before(advance) {
			time.Sleep(time.Second)
		}
		kept := b.Pipes[0]
		e.client.Snapshot(&a)
		if len(a.Pipes) != 1 || len(a.Capacity.Members) != 1 {
			t.Fatalf("%d pipes, %d members", len(a.Pipes), len(a.Capacity.Members))
		}
		if !pipes[0].At.Equal(a.At) || ids[0] != 0 || &a.Capacity.Members[0] != &members[0] {
			t.Fatal("the slices were not used again")
		}
		if pipes[1] != (PipeStats{}) || !reflect.DeepEqual(members[1], MemberSnapshot{}) {
			t.Fatalf("the ended pipe is kept: %+v %+v", pipes[1], members[1])
		}
		if len(b.Pipes) != 2 || b.Pipes[0] != kept || b.Pipes[1].Label != "second" || b.Capacity.Members[0].Pipes[0] != 0 {
			t.Fatalf("another snapshot changed: %+v", b)
		}
	})
}

// Following a session costs a bounded number of rounds while it closes, and ends.
func TestFollowChangesThroughClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		for range 3 {
			e.addPipe(t, PipeOptions{})
		}
		st, err := e.client.OpenUni(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Write(make([]byte, 100_000)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		rounds, started := 0, make(chan struct{}, 1)
		ended := make(chan struct{})
		go func() {
			defer close(ended)
			var now ConnSnapshot
			for {
				changed := e.client.Membership().Changed()
				e.client.Snapshot(&now)
				select {
				case started <- struct{}{}:
				default:
				}
				<-changed
				rounds++
				select {
				case <-e.client.Done():
					return
				default:
				}
				if rounds > 1000 {
					return
				}
			}
		}()
		<-started
		synctest.Wait()
		before, seq := rounds, uint64(0)
		e.client.peek(func() { seq = e.client.s.CapacitySeq() })
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		_ = e.client.Shutdown(ctx, 0, "")
		<-ended
		var changes int
		e.client.peek(func() { changes = int(e.client.s.CapacitySeq() - seq) })
		// A round without a change would be a loop that spins.
		if n := rounds - before; n < 2 || n > changes+1 {
			t.Fatalf("%d rounds for %d changes", n, changes)
		}
		select {
		case <-e.client.Membership().Changed():
		default:
			t.Fatal("a later follower would wait for ever")
		}
	})
}

// Pipe.Ping measures one pipe and leaves everything else as it was.
func TestPipePing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		p := e.addPipe(t, PipeOptions{})
		// An answer is also the proof that a probe of zmux's own would give.
		if _, err := p.Ping(t.Context()); err != nil {
			t.Fatal(err)
		}
		time.Sleep(10 * time.Second)
		before, asked := p.Stats(), time.Now()
		sent := p.Diagnostics().PingsSent
		errs := make(chan error, 3)
		for range cap(errs) {
			go func() {
				_, err := p.Ping(t.Context())
				errs <- err
			}()
		}
		for range cap(errs) {
			if err := <-errs; err != nil {
				t.Fatal(err)
			}
		}
		after := p.Stats()
		if n := p.Diagnostics().PingsSent - sent; n < 1 || n > 3 {
			t.Fatalf("%d pings", n)
		}
		if after.RTT.Latest.At().Before(asked) {
			t.Fatalf("no new reading: %v, asked %v", after.RTT.Latest.At(), asked)
		}
		if after.Health != before.Health || after.Revalidating || !after.Send.AcceptsNewData || after.Generation != before.Generation {
			t.Fatalf("the ping changed the pipe: %+v, before %+v", after.Health, before.Health)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := p.Ping(ctx); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled: %v", err)
		}
		if err := p.Abort(); err != nil {
			t.Fatal(err)
		}
		if _, err := p.Ping(t.Context()); !errors.Is(err, ErrPipeGone) {
			t.Fatalf("ended: %v", err)
		}
	})
}

// A snapshot taken while the counters are read shows one look at each
// connection, in the pipes as in Carriers.
func TestSnapshotCounters(t *testing.T) {
	e := newMemMPEnv(t, mpConfig(), mpConfig())
	e.addPipe(t, PipeOptions{})
	counter := new(carrierstats.Readout)
	defer runtime.KeepAlive(counter)
	sampler := carrierstats.For(counter, carrierstats.SourceQUICGo, func(r *carrierstats.Readout) carrierstats.Readout { return *r })
	pipes := e.client.Pipes()
	e.client.locked(func() {
		for _, p := range pipes {
			pd := e.client.pipes.get(uint64(p.ID()))
			pd.sampler, pd.sendCarrier = sampler, CarrierID(carrierstats.Cached(sampler).ID)
		}
	})
	at, stop, stopped := time.Now(), make(chan struct{}), make(chan struct{})
	sample := func() {
		at = at.Add(2 * time.Second)
		*counter = carrierstats.Readout{Sent: counter.Sent + 10, Lost: counter.Lost + 1, Known: true}
		sampler.SampleWith(func() time.Time { return at }, func(query func()) { query() })
	}
	sample()
	sample()
	go func() {
		defer close(stopped)
		for {
			select {
			case <-stop:
				return
			default:
				sample()
			}
		}
	}()
	defer func() { close(stop); <-stopped }()
	var now ConnSnapshot
	for range 5000 {
		e.client.Snapshot(&now)
		if len(now.Carriers) != 1 || len(now.Pipes) != 2 {
			t.Fatalf("%d pipes on %d connections", len(now.Pipes), len(now.Carriers))
		}
		for _, p := range now.Pipes {
			if loss := p.Send.Loss; !loss.has || !loss.At().Equal(now.Carriers[0].At) {
				t.Fatalf("pipe %d: loss of %v, counters of %v", p.PipeID, loss.At(), now.Carriers[0].At)
			}
		}
	}
}

func BenchmarkSnapshot(b *testing.B) {
	for _, n := range []int{1, 16, 256} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			cfg := mpConfig()
			cfg.Multipath.SteadyAttachments, cfg.Multipath.JoinHeadroom = n, new(0)
			server := mpConfig()
			server.Multipath.SteadyAttachments, server.Multipath.JoinHeadroom = n, new(0)
			e := newMemMPEnv(b, cfg, server)
			for range n - 1 {
				e.addPipe(b, PipeOptions{})
			}
			var now ConnSnapshot
			e.client.Snapshot(&now)
			if len(now.Pipes) != n {
				b.Fatalf("%d pipes", len(now.Pipes))
			}
			b.ReportAllocs()
			for b.Loop() {
				e.client.Snapshot(&now)
			}
		})
	}
}
