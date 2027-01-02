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

// coarseClock reads the time at a fixed granularity, as a host whose
// timer ticks every g does.
type coarseClock struct{ g time.Duration }

func (c coarseClock) Now() time.Time { return time.Now().Truncate(c.g) }
func (c coarseClock) AfterFunc(d time.Duration, f func()) timeshim.Timer {
	return time.AfterFunc(d, f)
}
func (c coarseClock) Resolution() time.Duration { return c.g }

// firstPipe is a custom scheduler that places everything on the first
// pipe: the session cannot prove that a stream had the pipe to itself.
type firstPipe struct{}

func (firstPipe) Pick(reqs []PickRequest, _ []PickPipe, out []PickAnswer) {
	for i := range reqs {
		out[i] = PickAnswer{}
	}
}

// TestDeliveryEvidenceCoarseClockBulk sends a bulk stream over a 768 KiB/s
// carrier that reports its unsent bytes, with both endpoints on a 5 ms
// clock. The sender's published delivery rates and the receiver's peer
// reports stay within 15% of the link rate, whether or not the sender can
// prove its backlog. A probe of the limiter sends less for a moment, and its
// windows say that this end held back. With the default receive windows the
// bulk transfer is proven backlogged after its start-up unless a custom
// scheduler places the stream.
func TestDeliveryEvidenceCoarseClockBulk(t *testing.T) {
	t.Run("proven", func(t *testing.T) { testDeliveryEvidenceBulk(t, nil) })
	t.Run("custom-scheduler", func(t *testing.T) { testDeliveryEvidenceBulk(t, SchedulerCustom(firstPipe{})) })
}

func testDeliveryEvidenceBulk(t *testing.T, scheduler Scheduler) {
	t.Helper()
	const (
		rate  = 768 << 10
		delay = 21700 * time.Microsecond
		bulk  = 6 * rate
	)
	proven := scheduler == nil
	synctest.Test(t, func(t *testing.T) {
		n := memnet.New()
		l, err := n.Listen(t.Context(), "tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = l.Close() }()
		n.SetLink(l.Addr().String(), memnet.LinkPair{To: memnet.Link{Rate: rate, Delay: delay}, From: memnet.Link{Delay: delay}})
		accepted := make(chan net.Conn, 1)
		go func() {
			b, _ := l.Accept()
			accepted <- b
		}()
		a, err := n.Dial(t.Context(), "tcp", l.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		b := <-accepted
		domain := NewClockDomain(coarseClock{5 * time.Millisecond})
		cfg := func() *Config {
			// The default receive windows: a bulk download proves its backlog
			// without an enlarged flow-control window.
			return &Config{Runtime: RuntimeConfig{ClockDomain: domain}, Scheduling: Scheduling{PeerQuality: true, Scheduler: scheduler}}
		}
		client, server := pair(t, a, b, cfg(), cfg())
		sent, err := client.Observation().EnableDirectionObservations(4096)
		if err != nil {
			t.Fatal(err)
		}
		received, err := server.Observation().EnableDirectionObservations(4096)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() {
			st, err := server.AcceptBi(context.Background())
			if err == nil {
				_, err = io.Copy(io.Discard, st)
			}
			done <- err
		}()
		st, err := client.TryOpenBi()
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		if _, err := st.Write(make([]byte, bulk)); err != nil {
			t.Fatal(err)
		}
		if err := st.Close(); err != nil {
			t.Fatal(err)
		}
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		t.Logf("bulk took %v (%.0f B/s)", time.Since(start), float64(bulk)/time.Since(start).Seconds())

		check := func(name string, c *Conn, cursor DirectionCursor, dir Directions) {
			t.Helper()
			dst := make([]DirectionObservation, 4096)
			read, err := c.Observation().ReadDirectionObservations(cursor, dst)
			if err != nil {
				t.Fatal(err)
			}
			// Every observation of the transfer, ordered by its end At:
			// Interval may be timed on the peer's clock, so At less
			// Interval need not be the previous observation's At.
			var count, backlogged, startup, locals int
			var held time.Duration
			lo, hi := 0.0, 0.0
			steady := false
			var provenAt time.Duration
			for _, o := range dst[:read.Count] {
				if o.Direction != dir || !o.Throughput.has || o.Throughput.At().Sub(start) > 5*time.Second {
					continue
				}
				v := float64(o.Throughput.value) / rate
				limit, _ := o.Limit.Last()
				if testing.Verbose() {
					t.Logf("%s: at %v interval %v bytes %d rate/link %.3f limit %v", name, o.Throughput.At().Sub(start), o.Throughput.Interval(), o.DeliveredBytes, v, limit)
				}
				count++
				switch {
				case limit == SendLimitNone:
					backlogged++
					if !steady {
						provenAt = o.Throughput.At().Sub(start)
					}
					steady = true
				case proven && steady && limit == SendLimitLocal:
					locals++
					held += o.Throughput.Interval()
				case proven && steady:
					t.Errorf("%s: observation at %v is %v after the backlog was proven", name, o.Throughput.At().Sub(start), limit)
				}
				if !steady {
					startup++
				}
				// The rate holds once the start-up has passed.
				if o.Throughput.At().Sub(start) < time.Second || limit == SendLimitLocal {
					continue
				}
				if lo == 0 || v < lo {
					lo = v
				}
				hi = max(hi, v)
			}
			t.Logf("%s: %d observations, %d backlogged, %d in the start-up, rate/link in [%.3f, %.3f]", name, count, backlogged, startup, lo, hi)
			if lo < 0.85 || hi > 1.15 {
				t.Errorf("%s: rate/link in [%.3f, %.3f] over %d observations, want within 15%%", name, lo, hi, count)
			}
			// The probe takes 200 ms and the round trip before it, which the
			// queue makes as long again. It falls into one long window or two,
			// or into the short ones of that time.
			if held > time.Second && locals > 2 {
				t.Errorf("%s: held back in %d windows, %v in all, after the backlog was proven", name, locals, held)
			}
			// The start-up is not proven backlogged; a proven transfer is
			// by 2.5 s, a report's span after the start-up, and stays so.
			if proven && (startup == 0 || backlogged == 0 || provenAt > 2500*time.Millisecond) || !proven && backlogged != 0 {
				t.Errorf("%s: %d of %d observations backlogged from %v, %d in the start-up, proven %v", name, backlogged, count, provenAt, startup, proven)
			}
		}
		check("sender delivery", client, sent.Cursor, Send)
		check("peer reports", server, received.Cursor, Receive)
	})
}
