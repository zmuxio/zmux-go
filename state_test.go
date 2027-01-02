package zmux

import (
	"errors"
	"io"
	"maps"
	"net"
	"net/netip"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/wire"
)

// exchange sends n bytes from c to s on a new stream and reads them there.
func exchange(t *testing.T, c, s *Conn, n int) {
	t.Helper()
	st, err := c.OpenUni(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		_, _ = st.Write(make([]byte, n))
		_ = st.Close()
	}()
	in, err := s.AcceptUni(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if got, err := io.Copy(io.Discard, in); err != nil || got != int64(n) {
		t.Fatalf("read %d bytes, %v", got, err)
	}
}

// Every pipe has its own statistics, all taken at one moment.
func TestStatsManyPipes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		added := e.addPipe(t, PipeOptions{Label: "second", SendPriority: Set[uint64](1)})
		time.Sleep(time.Millisecond) // a zero session time reads as none
		exchange(t, e.client, e.server, 100_000)
		time.Sleep(time.Second)
		all := allPipes(e.client)
		if len(all) != 2 || all[0].PipeID != 0 || all[1].PipeID != added.ID() || !all[0].At.Equal(all[1].At) {
			t.Fatalf("pipes %+v", all)
		}
		if all[1].Label != "second" || !all[1].JoinedLocally || !all[1].PeerAttached {
			t.Fatalf("added pipe %+v", all[1])
		}
		var sent uint64
		for _, p := range all {
			sent += p.Send.BytesSent
			if acked, ok := p.Send.BytesAcked.Get(); !ok || acked == 0 || acked > p.Send.BytesSent || p.Send.LastAckAt.IsZero() {
				t.Fatalf("pipe %d: %d of %d bytes acknowledged, last at %v", p.PipeID, acked, p.Send.BytesSent, p.Send.LastAckAt)
			}
			if flight, d := p.Send.BytesInFlight, detailsOf(t, e.client, p.PipeID); !flight.current || flight.value > 1000 || !d.AckDueAt.IsZero() || !d.FailsAt.IsZero() {
				t.Fatalf("idle pipe %d: %v in flight, due %v, fails %v", p.PipeID, flight, d.AckDueAt, d.FailsAt)
			}
		}
		if total := e.client.Stats(); total.Send.BytesSent != sent || total.Send.BytesWritten != 100_000 || total.Pipes.Active != 2 {
			t.Fatalf("session %+v, %d sent, %d written, %d pipes; pipes sent %d", total, total.Send.BytesSent, total.Send.BytesWritten, total.Pipes.Active, sent)
		}
		if got := e.server.Stats().Receive; got.BytesRead != 100_000 || got.BytesReceived != sent {
			t.Fatalf("receiver %+v, want %d bytes", got, sent)
		}
	})
}

// A pipe keeps its last values after the session has given it up.
func TestStatsAfterRemoval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		p := e.addPipe(t, PipeOptions{Label: "leaving"})
		if err := p.Update(PipeUpdate{SendPriority: Set[uint64](0)}); err != nil {
			t.Fatal(err)
		}
		exchange(t, e.client, e.server, 50_000)
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		if s := p.Stats(); !s.EndedAt.IsZero() || s.Send.AcceptsNewData || s.Send.State == OutboundActive {
			t.Fatalf("closing pipe %+v", s)
		}
		<-p.Done()
		ended := time.Now()
		time.Sleep(time.Minute)
		s := p.Stats()
		if !s.EndedAt.Equal(ended) || !s.At.Equal(ended) || s.PipeID != p.ID() || s.Label != "leaving" || s.Send.BytesSent == 0 || s.Receive.BytesReceived == 0 {
			t.Fatalf("removed pipe %+v", s)
		}
		if s.Send.State != OutboundClosed || s.Receive.State != InboundEnded || s.Send.Live || s.Receive.Live {
			t.Fatalf("removed pipe is %v and %v", s.Send.State, s.Receive.State)
		}
		d := p.Diagnostics()
		if !d.EndedAt.Equal(ended) || d.RecordsSent == 0 || d.Epoch == nil {
			t.Fatalf("removed pipe %+v", d)
		}
		lanes := p.Lanes()
		if !lanes.EndedAt.Equal(ended) || !p.ShapingStats().EndedAt.Equal(ended) || len(lanes.Send) != 1 || len(lanes.Receive) != 1 {
			t.Fatalf("removed pipe %+v", lanes)
		}
		if h := p.Stats().Health; h.Seq == 0 || h.Send.CanCarry || h.Receive.CanCarry {
			t.Fatalf("removed pipe %+v", h)
		}
		// The caller owns what it got.
		*d.Epoch, lanes.Send[0].Lane = 99, 99
		if again := p.Diagnostics(); *again.Epoch == 99 {
			t.Fatal("the epoch is shared with the caller")
		}
		if again := p.Lanes(); again.Send[0].Lane == 99 {
			t.Fatal("the lanes are shared with the caller")
		}
		if n := len(allPipes(e.client)); n != 1 {
			t.Fatalf("%d pipes listed", n)
		}
	})
}

// A session that has ended keeps its totals and the pipes it ended with.
func TestStatsAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		p := e.addPipe(t, PipeOptions{Label: "kept"})
		synctest.Wait() // the peer's first record arrives
		exchange(t, e.client, e.server, 50_000)
		_ = e.client.Close()
		waitDone(t, e.client)
		total := e.client.Stats()
		if total.Send.BytesWritten != 50_000 || total.Send.BytesUnsent != 0 || total.DrainOutcome == 0 {
			t.Fatalf("session %+v", total)
		}
		if s := p.Stats(); s.PipeID != p.ID() || s.Label != "kept" || s.Receive.BytesReceived == 0 || s.Send.Live || s.Send.AcceptsNewData {
			t.Fatalf("pipe %+v", s)
		}
		if e.client.Diagnostics().RecordsSent == 0 {
			t.Fatal("no records")
		}
		e.client.NetworkChanged()
		if after := e.client.Stats(); after.Send.BytesSent != total.Send.BytesSent {
			t.Fatal("NetworkChanged on an ended session sent something")
		}
	})
}

// Queries run beside traffic, pipe changes and the end of the session.
func TestStatsConcurrent(t *testing.T) {
	e := newMemMPEnv(t, mpConfig(), mpConfig())
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for _, c := range []*Conn{e.client, e.server} {
		wg.Go(func() {
			var now ConnSnapshot
			for {
				c.Snapshot(&now)
				_, _ = c.Stats(), c.Diagnostics()
				for _, p := range c.Pipes() {
					_ = p.Lanes()
					_ = p.Diagnostics()
					_ = p.Stats()
				}
				select {
				case <-stop:
					return
				default:
				}
			}
		})
	}
	for range 3 {
		p := e.addPipe(t, PipeOptions{})
		exchange(t, e.client, e.server, 100_000)
		e.client.NetworkChanged()
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
	}
	_ = e.client.Close()
	waitDone(t, e.client)
	close(stop)
	wg.Wait()
}

func TestStatsNilHandles(t *testing.T) {
	var c *Conn
	var p *Pipe
	//goland:noinspection GoMaybeNil // nil handles are allowed
	c.NetworkChanged()
	//goland:noinspection GoMaybeNil // nil handles are allowed
	if s := allPipes(c); s != nil || c.Stats() != (SessionStats{}) || c.Diagnostics() != (SessionDiagnostics{}) {
		t.Fatal("nil session has values")
	}
	//goland:noinspection GoMaybeNil // nil handles are allowed
	p.NetworkChanged()
	//goland:noinspection GoMaybeNil // nil handles are allowed
	if p.Stats() != (PipeStats{}) || p.Diagnostics() != (PipeDiagnostics{}) ||
		p.Lanes().Send != nil || p.ShapingStats().Accounts != nil {
		t.Fatal("nil pipe has values")
	}
}

// NetworkChanged drops what was measured, keeps streams and counts, and asks
// every pipe for a new round trip at once.
func TestNetworkChangedMeasuresAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		clk, cfg, server := fakeConfigs(func(c *Config) {
			c.Timeouts.MaxIdleTimeout = -1
			c.Scheduling.Liveness.ProbeInterval, c.Scheduling.Liveness.KeepAlivePeriod = -1, -1
		})
		h := newScriptedHost(t, cfg, server)
		c := h.conn
		defer c.locked(func() { c.s.EndInternal("fixture complete") })
		base := clk.Now()
		pipes := []PipeID{0, h.join(t).ID()}
		// answer acknowledges all of pipe id after a round trip of d.
		answer := func(id PipeID, d time.Duration) {
			t.Helper()
			clk.Advance(time.Millisecond)
			h.poll(t, id)
			clk.Advance(d)
			sent := pipeStatsOf(t, c, id).Send.BytesSent
			h.receive(t, id, wire.AppendAckEntry(wire.AppendPipeAckHeader(nil, true, uint64(clk.Now().Sub(base).Microseconds()), 1), wire.AckEntry{PipeID: uint64(id), Position: sent}))
		}
		for change := range uint64(3) {
			for _, id := range pipes {
				before := pipeStatsOf(t, c, id)
				if change != 0 {
					if d, ok := before.RTT.Smoothed.Last(); ok || before.Generation != change || !before.Revalidating {
						t.Fatalf("pipe %d after change %d: round trip %v, %v", id, change, d, before)
					}
				}
				want := time.Duration(20*(change+1)) * time.Millisecond
				answer(id, want)
				after := pipeStatsOf(t, c, id)
				if d, ok := after.RTT.Smoothed.Get(); change != 0 && (!ok || d != want || after.Revalidating) {
					t.Fatalf("pipe %d after change %d: round trip %v, want %v, %v", id, change, d, want, after)
				}
				if after.Send.BytesSent < before.Send.BytesSent {
					t.Fatalf("pipe %d: the count went back", id)
				}
			}
			c.NetworkChanged()
		}
	})
}

// A change of one pipe's network leaves the others alone.
func TestPipeNetworkChanged(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		p := e.addPipe(t, PipeOptions{})
		time.Sleep(time.Minute) // every pipe was probed
		other := pipeStatsOf(t, e.client, 0)
		p.NetworkChanged()
		if s := p.Stats(); s.Generation != 1 {
			t.Fatalf("generation %d", s.Generation)
		}
		// A round trip that began at the moment of the change could be of the
		// old path, and no time passes here without a sleep.
		time.Sleep(time.Second)
		if err := p.Revalidate(); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second)
		after := p.Stats()
		if _, ok := after.RTT.Latest.Get(); !ok || after.Revalidating || after.Send.State != OutboundActive {
			t.Fatalf("the pipe was not measured again: %v", after)
		}
		if got := pipeStatsOf(t, e.client, 0); got.Generation != 0 || !other.RTT.Smoothed.has || got.RTT.Smoothed.At().Before(other.RTT.Smoothed.At()) {
			t.Fatalf("the other pipe: %v, before %v", got, other)
		}
		if err := p.Abort(); err != nil {
			t.Fatal(err)
		}
		<-p.Done()
		waitPipeRetirement(t, p)
		p.NetworkChanged()
		if s := p.Stats(); s.Generation != 1 {
			t.Fatalf("a removed pipe changed: %v", s)
		}
	})
}

func wantEnded(t *testing.T, p *Pipe) {
	t.Helper()
	s, d := p.Stats(), p.Diagnostics()
	if s.EndedAt.IsZero() || s.At.IsZero() || d.EndedAt.IsZero() || p.Lanes().EndedAt.IsZero() || p.ShapingStats().EndedAt.IsZero() {
		t.Fatalf("no end of pipe %d: %v, %v", p.ID(), s.EndedAt, d.EndedAt)
	}
	if s.PipeID != p.ID() || d.PipeID != p.ID() || s.Send.State == OutboundActive || s.Receive.State == InboundOpen || p.Stats().Health.Send.CanCarry {
		t.Fatalf("pipe %d looks alive: %+v", p.ID(), s)
	}
}

// The handle of a pipe that the peer never confirmed has an end too.
func TestStatsOfAnUnconfirmedPipe(t *testing.T) {
	for name, end := range map[string]func(*Pipe) error{"close": (*Pipe).Close, "abort": (*Pipe).Abort, "timeout": func(*Pipe) error { return nil }} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newMemMPEnv(t, mpConfig(), mpConfig())
				gate := make(chan struct{})
				defer close(gate)
				a, b := net.Pipe()
				go func() { _ = e.lst.HandlePipe(t.Context(), NetPipe(b), PipeHint{}) }()
				p, err := e.client.AddPipe(t.Context(), NetPipe(holdLaterWrites(a, gate)), PipeOptions{ReturnOnReply: true, Label: "early"})
				if err != nil {
					t.Fatal(err)
				}
				if s := p.Stats(); !s.EndedAt.IsZero() || s.PeerAttached {
					t.Fatalf("unconfirmed pipe %+v", s)
				}
				if err := end(p); err != nil {
					t.Fatal(err)
				}
				<-p.Done()
				waitPipeRetirement(t, p)
				wantEnded(t, p)
				if s := p.Stats(); s.Label != "early" || s.StartedAt.IsZero() {
					t.Fatalf("the last values are lost: %+v", s)
				}
			})
		})
	}
}

// A pipe that the host refused before it started leaves no last values, but
// its handle does not look alive.
func TestStatsOfARefusedPipe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newActiveRig()
		scfg := mpConfig()
		r.configure(scfg)
		e := r.env(t, scfg)
		r.join(t, e)
		point := <-r.entered
		p, ok := e.server.Pipe(point.Pipe)
		if !ok {
			t.Fatal("the held pipe has no handle")
		}
		r.release <- errors.New("refused")
		if err := <-r.ctxErr; err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Minute)
		wantEnded(t, p)
	})
}

// A session of one pipe has an end like any other.
func TestSinglePipeAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _ := bubblePair(t, func() *Config { return &Config{} })
		p, _ := c.Pipe(0)
		if !c.Stats().EndedAt.IsZero() || !p.Stats().EndedAt.IsZero() {
			t.Fatal("ended at the start")
		}
		_ = c.Close()
		waitDone(t, c)
		total := c.Stats()
		time.Sleep(time.Minute)
		s, d := p.Stats(), p.Diagnostics()
		if s.Send.State != OutboundClosed || s.Receive.State != InboundEnded || s.Send.Live || s.Receive.Live ||
			s.EndedAt.IsZero() || !s.EndedAt.Equal(total.EndedAt) || !d.EndedAt.Equal(s.EndedAt) || !c.Stats().At.Equal(total.EndedAt) {
			t.Fatalf("session %+v, pipe %+v", total, s)
		}
	})
}

// movingWriter reports counters and addresses of a connection that the test moves.
type movingWriter struct {
	io.WriteCloser
	sampler *carrierstats.Sampler
}

func (w movingWriter) CarrierSampler() *carrierstats.Sampler { return w.sampler }

type movingConn struct {
	mu            sync.Mutex
	at            carrierstats.Readout
	local, remote netip.AddrPort
}

func (m *movingConn) move(local, remote string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.local, m.remote = netip.MustParseAddrPort(local), netip.MustParseAddrPort(remote)
}

func (m *movingConn) set(f func(*carrierstats.Readout)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f(&m.at)
}

// A QUIC connection that moves to another network raises Generation by one and
// drops what was measured, loss included.
func TestCarrierMigration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		m := &movingConn{at: carrierstats.Readout{Known: true, Sent: 100}}
		m.move("192.0.2.1:1000", "192.0.2.9:443")
		sampler := carrierstats.ForQUIC(m, func(m *movingConn) (sent, lost uint64) {
			m.mu.Lock()
			defer m.mu.Unlock()
			return m.at.Sent, m.at.Lost
		}, func(m *movingConn) carrierstats.Route {
			m.mu.Lock()
			defer m.mu.Unlock()
			return carrierstats.Route{Local: m.local, Remote: m.remote, RTT: time.Millisecond}
		})
		pio, err := e.pipeDialer()(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		pio.W = movingWriter{pio.W, sampler}
		p, err := e.client.AddPipe(t.Context(), pio, PipeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		first, _ := e.client.Pipe(0)
		if err := first.Update(PipeUpdate{SendPriority: Set[uint64](9)}); err != nil {
			t.Fatal(err)
		}
		send := func() {
			t.Helper()
			exchange(t, e.client, e.server, 100)
			synctest.Wait()
		}
		traffic := func(sent, lost uint64) { // in every second
			t.Helper()
			for range 4 {
				m.set(func(r *carrierstats.Readout) { r.Sent += sent; r.Lost += lost })
				time.Sleep(time.Second)
				send()
			}
		}
		traffic(200, 2)
		s := pipeStat(t, p)
		if loss, ok := s.Send.Loss.Get(); !ok || loss.Rate() != 0.01 || loss.Unit != LossUnitQUICPackets || s.Generation != 0 {
			t.Fatalf("loss %+v, generation %d", s.Send.Loss, s.Generation)
		}
		m.move("192.0.2.1:1000", "192.0.2.9:500")
		traffic(100, 0)
		if s = pipeStat(t, p); s.Generation != 0 {
			t.Fatal("another port of the peer counted as a move")
		}
		m.move("198.51.100.1:1000", "192.0.2.9:500")
		m.set(func(r *carrierstats.Readout) { r.Sent += 50 })
		for range 2 {
			time.Sleep(time.Second)
			send()
		}
		if s = pipeStat(t, p); s.Generation != 1 {
			t.Fatalf("generation %d after one move", s.Generation)
		}
		if loss, ok := s.Send.Loss.Last(); ok {
			t.Fatalf("loss of the old path %+v", loss)
		}
		traffic(200, 20)
		s = pipeStat(t, p)
		if loss, ok := s.Send.Loss.Get(); !ok || loss.Rate() != 0.1 || s.Generation != 1 {
			t.Fatalf("loss %+v, generation %d", s.Send.Loss, s.Generation)
		}
		if other := pipeStatsOf(t, e.client, 0); other.Generation != 0 {
			t.Fatal("the move touched another pipe")
		}
	})
}

// Using a snapshot again allocates nothing.
func TestSnapshotAllocation(t *testing.T) {
	e := newMemMPEnv(t, mpConfig(), mpConfig())
	e.addPipe(t, PipeOptions{})
	dst := snapshotOf(e.client)
	if n := testing.AllocsPerRun(100, func() { e.client.Snapshot(&dst) }); n != 0 {
		t.Fatalf("%v allocations", n)
	}
}

// What waits is split by what it waits for.
func TestStatsBlockedBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, cfg, server := fakeConfigs(func(c *Config) { c.Timeouts.MaxIdleTimeout = -1 })
		server.Windows = Windows{InitialStreamReceiveWindow: 64 << 10, InitialConnectionReceiveWindow: 96 << 10}
		// The peer of this host never answers, so no window opens again.
		h := newScriptedHost(t, cfg, server)
		c := h.conn
		defer c.locked(func() { c.s.EndInternal("fixture complete") })
		var streams []*SendStream
		for range 2 {
			st, err := c.TryOpenUni()
			if err != nil {
				t.Fatal(err)
			}
			streams = append(streams, st)
			go func() { _, _ = st.Write(make([]byte, 100<<10)) }()
			synctest.Wait()
		}
		for range 32 { // 96 KiB in the small writes of an unmeasured pipe
			h.poll(t, 0)
		}
		synctest.Wait()
		s := c.Stats().Send
		// 128 KiB fit the stream windows, 96 KiB of it the session window.
		const small = 100 // a preamble in front of each stream
		if beyond := s.BytesBlockedByStreamWindows; beyond < 72<<10 || beyond > 72<<10+small ||
			s.BytesBlockedBySessionWindow < 32<<10-small || s.BytesBlockedBySessionWindow > 32<<10+small ||
			beyond+s.BytesBlockedBySessionWindow != s.BytesUnsent || s.WindowRemaining != 0 || s.BytesBlockedByStreamLimit != 0 {
			t.Fatalf("session: %+v", s)
		}
		var unsent, beyond uint64
		for _, st := range streams {
			x := st.Stats().Send
			unsent += x.BytesUnsent
			beyond += x.BytesUnsent - min(x.BytesUnsent, x.WindowRemaining)
			st.Reset(0)
		}
		if unsent != s.BytesUnsent || beyond != s.BytesBlockedByStreamWindows {
			t.Fatalf("streams: %d unsent, %d beyond their windows; session %+v", unsent, beyond, s)
		}
		if s := c.Stats().Send; s.BytesUnsent != 0 || s.BytesBlockedByStreamWindows != 0 || s.BytesBlockedBySessionWindow != 0 {
			t.Fatalf("after the resets: %+v", s)
		}
	})
}

// A new subscriber hears of every pipe that has measurements, then at most
// once a second of each.
func TestPipeQualityNotification(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		p := e.addPipe(t, PipeOptions{})
		exchange(t, e.client, e.server, 1000)
		time.Sleep(time.Minute)
		var mu sync.Mutex
		counts := make(map[PipeID]int)
		seen := func() map[PipeID]int {
			synctest.Wait()
			mu.Lock()
			defer mu.Unlock()
			return maps.Clone(counts)
		}
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				ev, err := e.client.NextEvent(t.Context())
				if err != nil {
					return
				}
				if ev.Kind == EventPipeQualityChanged {
					mu.Lock()
					counts[ev.PipeID]++
					mu.Unlock()
				}
				select {
				case <-stop:
					return
				default:
				}
			}
		}()
		if n := seen(); len(n) != 2 || n[0] != 1 || n[p.ID()] != 1 {
			t.Fatalf("new subscriber: %v", n)
		}
		for range 50 {
			time.Sleep(100 * time.Millisecond)
			if err := p.Revalidate(); err != nil {
				t.Fatal(err)
			}
		}
		if n := seen()[p.ID()]; n < 4 || n > 8 {
			t.Fatalf("%d events in 5 s of measurements", n)
		}
		close(stop)
		_ = e.client.Close()
		waitDone(t, e.client)
		<-done
	})
}
