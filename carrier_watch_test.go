package zmux

import (
	"io"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/zmuxio/zmux-go/internal/carrierstats"
	"github.com/zmuxio/zmux-go/internal/core"
)

// stuckWriter stops taking bytes while hold is closed over.
type stuckWriter struct {
	io.WriteCloser
	sampler *carrierstats.Sampler
	hold    chan struct{} // not nil: a write waits for it
	m       *movingConn
}

func (w *stuckWriter) CarrierSampler() *carrierstats.Sampler { return w.sampler }

func (w *stuckWriter) Write(p []byte) (int, error) {
	w.m.mu.Lock()
	hold := w.hold
	w.m.mu.Unlock()
	if hold != nil {
		<-hold
	}
	return w.WriteCloser.Write(p)
}

// The counters of a carrier are read while a write is stuck, and no more once
// the pipe is idle.
func TestCarrierSamplingFollowsTraffic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		quiet := func() *Config {
			cfg := mpConfig()
			cfg.Timeouts.MaxIdleTimeout = -1
			cfg.Scheduling.Liveness = Liveness{ProbeInterval: -1, KeepAlivePeriod: -1, StandbyProbe: -1, DeadTimeout: -1}
			return cfg
		}
		e := newMemMPEnv(t, quiet(), quiet())
		m := &movingConn{at: carrierstats.Readout{Known: true, Sent: 100}}
		reads := 0
		sampler := carrierstats.For(m, carrierstats.SourceQUICGo, func(m *movingConn) carrierstats.Readout {
			m.mu.Lock()
			defer m.mu.Unlock()
			reads++
			return m.at
		})
		pio, err := e.pipeDialer()(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		w := &stuckWriter{WriteCloser: pio.W, sampler: sampler, m: m}
		pio.W = w
		p, err := e.client.AddPipe(t.Context(), pio, PipeOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if s := p.Stats(); s.Send.CarrierID == (CarrierID{}) || s.Send.CarrierID != carrierOf(e.client, p.ID()).CarrierID {
			t.Fatalf("connection %v", s.Send.CarrierID)
		}
		time.Sleep(time.Minute)
		hold := make(chan struct{})
		m.set(func(*carrierstats.Readout) { w.hold = hold })
		first, _ := e.client.Pipe(0)
		if err := first.Update(PipeUpdate{SendPriority: Set[uint64](9)}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(5 * time.Second)
		st, err := e.client.OpenUni(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.Write([]byte("stuck")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for i := range 10 {
			time.Sleep(time.Second)
			m.set(func(r *carrierstats.Readout) { r.Sent += 10; r.Lost += 5 })
			synctest.Wait()
			if loss, ok := p.Stats().Send.Loss.Get(); i >= 3 && (!ok || loss.Rate() != 0.5) {
				t.Fatalf("second %d of a stuck write: loss %v, sample %+v", i, loss, carrierOf(e.client, p.ID()))
			}
		}
		m.set(func(*carrierstats.Readout) { w.hold = nil })
		close(hold)
		time.Sleep(5 * time.Second)
		s, sample := p.Stats(), carrierOf(e.client, p.ID())
		counters, _ := sample.Counters.Get()
		if _, ok := s.Send.Loss.Get(); ok || counters.Sent != 200 {
			t.Fatalf("idle pipe: loss %+v, counters %+v", s.Send.Loss, counters)
		}
		m.mu.Lock()
		before := reads
		m.mu.Unlock()
		time.Sleep(time.Hour)
		m.mu.Lock()
		defer m.mu.Unlock()
		if reads != before {
			t.Fatalf("%d reads in an idle hour", reads-before)
		}
		runtime.KeepAlive(st) // a stream that is dropped is reset, which is traffic
	})
}

// Keep-alives, probes and their acknowledgements pass on an idle pipe without
// any sampling of its carrier, which would wake the session again each time.
func TestIdlePipeSamplesNothing(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		probing := func() *Config {
			cfg := mpConfig()
			cfg.Scheduling.Liveness = Liveness{ProbeInterval: 5 * time.Second, KeepAlivePeriod: 5 * time.Second}
			return cfg
		}
		e := newMemMPEnv(t, probing(), probing())
		p := e.addPipe(t, PipeOptions{})
		m := &movingConn{at: carrierstats.Readout{Known: true}}
		reads := 0
		sampler := carrierstats.For(m, carrierstats.SourceQUICGo, func(m *movingConn) carrierstats.Readout {
			m.mu.Lock()
			defer m.mu.Unlock()
			reads++
			m.at.Sent++ // the probes count as well
			return m.at
		})
		e.client.locked(func() {
			for _, pd := range e.client.pipes.all {
				pd.sampler, pd.receiveSampler = sampler, sampler
			}
		})
		time.Sleep(time.Second)
		exchange(t, e.client, e.server, 1000)
		time.Sleep(10 * time.Second)
		if m.set(func(*carrierstats.Readout) {}); reads == 0 {
			t.Fatal("no sample of a transfer")
		}
		before, probes := reads, p.Diagnostics().PingsAnswered
		for range 600 {
			time.Sleep(time.Second)
			synctest.Wait()
			var next core.Time
			e.client.peek(func() { next = e.client.sampling.Next() })
			if next != core.Never {
				t.Fatalf("the session wakes for a sample at %v", next)
			}
		}
		if reads != before || p.Diagnostics().PingsAnswered == probes {
			t.Fatalf("%d samples, %d probes of an idle pipe", reads-before, p.Diagnostics().PingsAnswered-probes)
		}
		runtime.KeepAlive(m)
	})
}
