package zmux

import (
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/netx"
	"github.com/djylb/timeshim"
	"github.com/zmuxio/zmux-go/shaping"
)

// reportingConn is a delayed carrier with an unsent count, which it may be
// unable to tell.
type reportingConn struct {
	*delayConn
	tells bool
}

func (c reportingConn) Unsent() (uint64, bool) { return 0, c.tells }

// flushShaper ends the carrier write with every record of 16000 bytes.
type flushShaper struct{}

func (flushShaper) Capabilities() shaping.Caps { return shaping.CapPlan }
func (flushShaper) BeginRecords() shaping.RecordCursor {
	return shaping.RecordFunc(func(shaping.RecordView) shaping.RecordPlan {
		return shaping.RecordPlan{MaxLen: 16000, Flush: true}
	})
}
func (flushShaper) OnEvent(*shaping.Event, *shaping.Effects) {}

type wrapListener struct {
	net.Listener
	wrap func(net.Conn) net.Conn
}

func (l wrapListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return l.wrap(c), nil
}

// TestBacklogBoundKeepsWriting: one direction on a carrier with an unsent
// count fills the round trip by itself. A turn that used up the bound once
// left the writer asleep until the next acknowledgement, also when a shaper
// splits the turn into several writes.
func TestBacklogBoundKeepsWriting(t *testing.T) {
	for _, tc := range []struct{ tells, flush bool }{{true, false}, {false, false}, {true, true}} {
		synctest.Test(t, func(t *testing.T) {
			const rtt = 200 * time.Millisecond
			const size = 4 << 20
			carrier := func(c net.Conn) net.Conn {
				return reportingConn{newDelayConn(c, rtt/2, 125e6, 64<<20), tc.tells}
			}
			cfg := func() *Config {
				c := mpConfig()
				c.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
				if tc.flush {
					c.Shaping.Shaper = &ShapingPolicy{
						Factory: func(ShapedPipe) shaping.Shaper { return flushShaper{} },
						Budget:  shaping.Lightweight,
					}
				}
				return c
			}
			ln := netx.NewChanListener(nil, 0)
			e := startMPEnv(t, cfg(), listenerFor(cfg()), wrapListener{ln, carrier},
				func(ctx context.Context) (net.Conn, error) {
					c, err := ln.Dial(ctx, nil)
					if err != nil {
						return nil, err
					}
					return carrier(c), nil
				})
			time.Sleep(2 * rtt) // the setup's own traffic is over
			got := make(chan time.Time, 1)
			go func() {
				defer close(got)
				st, err := e.server.AcceptBi(t.Context())
				if err != nil {
					t.Error(err)
					return
				}
				if n, err := io.Copy(io.Discard, st); n != size || err != nil {
					t.Errorf("read %d, %v", n, err)
				}
				got <- time.Now()
			}()
			start := time.Now()
			st, err := e.client.OpenBi(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if _, err := st.Write(make([]byte, size)); err != nil {
				t.Fatal(err)
			}
			_ = st.Close()
			d := (<-got).Sub(start)
			t.Logf("%+v: 4 MiB in %v", tc, d)
			if d > 8*rtt {
				t.Errorf("%+v: 4 MiB took %v, over 8 round trips", tc, d)
			}
		})
	}
}

type recheckReporter struct {
	net.Conn
	queries, writes   atomic.Int64
	high, unavailable atomic.Bool
}

func (w *recheckReporter) Write(b []byte) (int, error) {
	w.writes.Add(1)
	return w.Conn.Write(b)
}

func (w *recheckReporter) Unsent() (uint64, bool) {
	w.queries.Add(1)
	if w.high.Load() {
		return 1 << 30, true
	}
	return 0, !w.unavailable.Load()
}

func TestBacklogReporterRecheck(t *testing.T) {
	for _, tc := range []struct {
		name        string
		rechecks    int
		unavailable bool
	}{{"unavailable", 0, true}, {"drained", 50, false}, {"withdrawn", 50, true}} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				a, b := net.Pipe()
				w := &recheckReporter{Conn: a}
				cfg := &Config{}
				cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
				c, s := pair(t, w, b, cfg, cfg)
				synctest.Sleep(time.Second)
				synctest.Wait()
				w.high.Store(true)
				start := w.queries.Load()
				st, err := c.TryOpenBi()
				if err != nil {
					t.Fatal(err)
				}
				if _, err = st.Write([]byte("x")); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if w.queries.Load() == start {
					t.Fatal("missing initial backlog query")
				}
				first := w.queries.Load()
				sent := w.writes.Load()
				for i := range tc.rechecks {
					before := w.queries.Load()
					synctest.Sleep(20 * time.Millisecond)
					synctest.Wait()
					if w.queries.Load() == before || w.writes.Load() != sent {
						t.Fatalf("recheck %d: queries %d to %d, writes %d to %d", i+1, before, w.queries.Load(), sent, w.writes.Load())
					}
				}
				reads := w.queries.Load() - first
				w.unavailable.Store(tc.unavailable)
				w.high.Store(false)
				ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
				defer cancel()
				in, err := s.AcceptBi(ctx)
				synctest.Wait()
				t.Logf("blocked rechecks %d, reads %d, total queries %d", tc.rechecks, reads, w.queries.Load()-start)
				if w.queries.Load() <= first+reads || err != nil {
					t.Fatalf("write failed to resume: %v", err)
				}
				var data [1]byte
				if _, err := io.ReadFull(in, data[:]); err != nil || data[0] != 'x' {
					t.Fatalf("read: %q %v", data, err)
				}
			})
		})
	}
}
