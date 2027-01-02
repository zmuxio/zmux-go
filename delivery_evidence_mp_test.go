package zmux

import (
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/netx/memnet"
	"github.com/djylb/timeshim"
)

// TestDeliveryEvidenceAffinityBacklog sends two bulk streams over two
// pipes, each on its own rate-limited link. Under the affinity scheduler
// each stream is bound to one pipe: both pipes prove their backlog and the
// session's member feeds the link rate to the carrier cache. Streams the
// scheduler spreads over both pipes show no backlog. They feed the capacity
// that the path measured by itself, or nothing.
func TestDeliveryEvidenceAffinityBacklog(t *testing.T) {
	t.Run("bound", func(t *testing.T) { testDeliveryEvidenceAffinity(t, false) })
	t.Run("unbound", func(t *testing.T) { testDeliveryEvidenceAffinity(t, true) })
}

func testDeliveryEvidenceAffinity(t *testing.T, unbound bool) {
	t.Helper()
	const (
		rate  = 512 << 10
		delay = 15 * time.Millisecond
	)
	synctest.Test(t, func(t *testing.T) {
		n := memnet.New()
		listen := func() net.Listener {
			l, err := n.Listen(t.Context(), "tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			n.SetLink(l.Addr().String(), memnet.LinkPair{To: memnet.Link{Rate: rate, Delay: delay}, From: memnet.Link{Delay: delay}})
			return l
		}
		first, second := listen(), listen()
		cfg := mpConfig()
		cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		cfg.Scheduling.Scheduler = SchedulerAffinity()
		// Flow control never holds a stream back: only the links do.
		cfg.Windows = Windows{InitialStreamReceiveWindow: 16 << 20, MaxStreamReceiveWindow: 16 << 20, InitialConnectionReceiveWindow: 64 << 20, MaxConnectionReceiveWindow: 64 << 20}
		lc := listenerFor(cfg)
		lc.InstanceID = []byte("instance")
		env := startMPEnv(t, cfg, lc, first, func(ctx context.Context) (net.Conn, error) {
			return n.Dial(ctx, "tcp", first.Addr().String())
		})
		go func() {
			for {
				c, err := second.Accept()
				if err != nil {
					return
				}
				go func() { _ = env.lst.HandlePipe(context.Background(), NetPipe(c), PipeHint{}) }()
			}
		}()
		t.Cleanup(func() { _ = second.Close() })
		cache, err := NewCarrierCache(CarrierCacheOptions{ClockDomain: cfg.Runtime.ClockDomain})
		if err != nil {
			t.Fatal(err)
		}
		installTestController(t, "affinity", env, cache)
		nc, err := n.Dial(t.Context(), "tcp", second.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := env.client.AddPipe(t.Context(), NetPipe(nc), PipeOptions{}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(time.Second) // both pipes settle before the transfer
		sent, err := env.client.Observation().EnableDirectionObservations(4096)
		if err != nil {
			t.Fatal(err)
		}
		const streams = 2
		received := make(chan error, streams)
		go func() {
			for range streams {
				st, err := env.server.AcceptBi(context.Background())
				if err != nil {
					received <- err
					return
				}
				go func() {
					_, err := io.Copy(io.Discard, st)
					received <- err
				}()
			}
		}()
		bulk := make([]byte, 5*rate)
		done := make(chan error, streams)
		for i := range streams {
			// One stream ends first: its pipe then carries little else.
			bulk := bulk[:len(bulk)*(4+i)/5]
			st, err := env.client.TryOpenBi()
			if err != nil {
				t.Fatal(err)
			}
			if unbound {
				// The scheduler spreads the stream over the pipes.
				if err := st.SetScheduler(SchedulerSpreadRoundRobin()); err != nil {
					t.Fatal(err)
				}
			}
			go func() {
				_, err := st.Write(bulk)
				if err == nil {
					err = st.Close()
				}
				done <- err
			}()
		}
		for range streams {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		// The cache keeps a rate about as long as the next window takes to
		// confirm it, so read it while the longer stream still arrives.
		var score CarrierScore
		for i := range streams {
			if err := <-received; err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				score = cache.Score("repair", CarrierByteStream, "")
			}
		}
		dst := make([]DirectionObservation, 4096)
		read, err := env.client.Observation().ReadDirectionObservations(sent.Cursor, dst)
		if err != nil {
			t.Fatal(err)
		}
		backlogged := map[PipeID]int{}
		windows := map[PipeID]int{}
		for _, o := range dst[:read.Count] {
			if o.Direction != Send || !o.Throughput.has {
				continue
			}
			windows[o.PipeID]++
			if testing.Verbose() && o.Limit.has {
				t.Logf("pipe %d at %v interval %v bytes %d limit %v", o.PipeID, o.Throughput.At(), o.Throughput.Interval(), o.DeliveredBytes, o.Limit)
			}
			if o.Limit.value == SendLimitNone {
				backlogged[o.PipeID]++
			}
		}
		t.Logf("windows %v, backlogged %v, cached rate %.0f", windows, backlogged, score.Rate.Value)
		if len(windows) != 2 {
			t.Fatalf("delivery windows on %d pipes, want 2", len(windows))
		}
		for p, w := range windows {
			switch {
			case !unbound && backlogged[p] == 0:
				t.Errorf("pipe %d: none of %d windows backlogged", p, w)
			case unbound && backlogged[p] != 0:
				t.Errorf("pipe %d: %d of %d windows backlogged with spread streams", p, backlogged[p], w)
			}
		}
		if v := score.Rate.Value / rate; (v < 0.85 || v > 1.15) && (!unbound || v != 0) {
			t.Errorf("cached rate %.0f, link %d, unbound %v", score.Rate.Value, rate, unbound)
		}
	})
}
