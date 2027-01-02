package carrierstats

import (
	"net/netip"
	"runtime"
	"testing"
	"testing/synctest"
	"time"
)

type testConn struct {
	reads   int
	readout Readout
}

func readTestConn(c *testConn) Readout {
	c.reads++
	return c.readout
}

func TestSharedObservation(t *testing.T) {
	now := time.Unix(10, 0)
	clock := func() time.Time { return now }
	a := &testConn{readout: Readout{Sent: 42, Lost: 6, Known: true}}
	s := For(a, SourceQUICGo, readTestConn)
	s.prime(clock)
	first := s.SampleWith(clock, runQuery)
	now = now.Add(time.Second - 1)
	a.readout.Lost = 2
	if got := For(a, SourceQUICGo, readTestConn).SampleWith(clock, runQuery); got != first || a.reads != 1 {
		t.Fatalf("cached observation = %+v, reads = %d", got, a.reads)
	}
	now = now.Add(1)
	s.SampleWith(clock, runQuery) // the refresh itself still returns first
	next := s.SampleWith(clock, runQuery)
	if next.ID != first.ID || next.Generation != 0 || next.Lost != a.readout.Lost || !next.At.Equal(first.At) || a.reads != 2 {
		t.Fatalf("QUIC correction refreshed an interval without sends: %+v, reads = %d", next, a.reads)
	}
	now = now.Add(time.Second)
	a.readout.Sent = 3
	s.SampleWith(clock, runQuery)
	if got := s.SampleWith(clock, runQuery); got.ID != first.ID || got.Generation != 1 {
		t.Fatalf("reset = %+v", got)
	}
	runtime.KeepAlive(a)
	b := &testConn{}
	replacement := For(b, SourceQUICGo, readTestConn)
	replacement.prime(clock)
	if got := replacement.SampleWith(clock, runQuery); got.ID == first.ID || got.Generation != 0 || got.Known {
		t.Fatalf("replacement = %+v", got)
	}
	runtime.KeepAlive(b)
}

func TestLinuxWrapAndReset(t *testing.T) {
	now := time.Unix(10, 0)
	clock := func() time.Time { return now }
	c := &testConn{readout: Readout{Sent: 1<<32 - 5, Lost: 1<<32 - 10, Known: true}}
	s := For(c, SourceLinuxTCPInfo, readTestConn)
	s.prime(clock)
	first := s.SampleWith(clock, runQuery)
	now = now.Add(time.Second)
	c.readout.Sent, c.readout.Lost = 10, 3
	s.SampleWith(clock, runQuery)
	if got := s.SampleWith(clock, runQuery); got.Sent != 1<<32+10 || got.Lost != 1<<32+3 || got.Generation != 0 {
		t.Fatalf("wrap = %+v", got)
	}
	now = now.Add(time.Second)
	c.readout.Sent, c.readout.Lost = 2, 0
	s.SampleWith(clock, runQuery)
	if got := s.SampleWith(clock, runQuery); got.ID != first.ID || got.Sent != 2 || got.Lost != 0 || got.Generation != 1 {
		t.Fatalf("reset = %+v", got)
	}
	runtime.KeepAlive(c)
}

func TestKnownProviderAdoptsConnection(t *testing.T) {
	now := time.Unix(10, 0)
	clock := func() time.Time { return now }
	conn := &testConn{readout: Readout{Known: true}}
	unknown := Unknown(conn)
	unknown.prime(clock)
	first := unknown.SampleWith(clock, runQuery)
	s := For(conn, SourceQUICGo, readTestConn)
	var query func()
	if got := s.SampleWith(clock, func(run func()) { query = run }); !got.At.IsZero() || conn.reads != 0 || query == nil {
		t.Fatalf("observation during upgrade = %+v, reads = %d", got, conn.reads)
	}
	if got := Cached(s); !got.At.IsZero() {
		t.Fatalf("cached observation during upgrade = %+v", got)
	}
	query()
	got := Unknown(conn).SampleWith(clock, runQuery)
	if got.ID != first.ID || got.Source != SourceQUICGo || !got.Known || conn.reads != 1 {
		t.Fatalf("observed provider = %+v, reads = %d", got, conn.reads)
	}
}

func runQuery(query func()) { query() }

func TestConcurrentReadsReturnStaleSample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		reads := 0
		s := &Sampler{last: Observation{Source: SourceQUICGo}, read: func() Readout {
			reads++
			if reads == 2 {
				close(started)
				<-release
			}
			return Readout{Sent: uint64(reads), Known: true}
		}}
		Prime(s)
		first := Sample(s)
		time.Sleep(time.Second)
		if got := Sample(s); got != first {
			t.Errorf("refreshing read returned %+v, want %+v", got, first)
		}
		<-started
		const n = 128
		results := make(chan Observation, n)
		for range n {
			go func() { results <- Sample(s) }()
		}
		synctest.Wait()
		if len(results) != n || reads != 2 {
			t.Errorf("completed %d reads, queried %d times", len(results), reads)
		}
		for len(results) > 0 {
			if got := <-results; got != first {
				t.Errorf("concurrent read returned %+v, want %+v", got, first)
			}
		}
		close(release)
		synctest.Wait()
		if got := Sample(s); got.Sent != 2 || !got.At.After(first.At) {
			t.Errorf("completed refresh = %+v", got)
		}
	})
}

func TestIdleSamplers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const n = 1000
		samplers := make([]Sampler, n)
		reads := 0
		for i := range samplers {
			samplers[i].read = func() Readout {
				reads++
				return Readout{}
			}
			Prime(&samplers[i])
		}
		if allocs := testing.AllocsPerRun(1, func() { time.Sleep(10 * time.Second) }); allocs != 0 {
			t.Errorf("allocations during idle = %v", allocs)
		}
		synctest.Wait()
		if reads != n {
			t.Fatalf("native queries during idle = %d", reads-n)
		}
	})
}

func TestFirstKnownProviderStays(t *testing.T) {
	conn := &testConn{readout: Readout{Known: true, Sent: 3}}
	s := For(conn, SourceQUICGo, readTestConn)
	other := For(conn, SourceLinuxTCPInfo, func(*testConn) Readout {
		t.Fatal("second provider queried")
		return Readout{}
	})
	Prime(other)
	got := Cached(s)
	if other != s || got.Source != SourceQUICGo || got.Sent != 3 || conn.reads != 1 {
		t.Fatalf("first provider observation = %+v, reads = %d", got, conn.reads)
	}
}

func TestUnavailableProviderPublishesOnce(t *testing.T) {
	for _, source := range []Source{SourceWindowsSIOTCPInfo, SourceUnknown} {
		t.Run(string(source), func(t *testing.T) {
			now := time.Unix(10, 0)
			clock := func() time.Time { return now }
			reads := 0
			s := &Sampler{last: Observation{Source: source}, read: func() Readout {
				reads++
				return Readout{}
			}}
			s.prime(clock)
			first := Cached(s)
			now = now.Add(time.Hour)
			if got := s.SampleWith(clock, runQuery); got != first || got.Source != source || got.Known || reads != 1 {
				t.Fatalf("unavailable observation = %+v, reads = %d", got, reads)
			}
		})
	}
}

func TestPrimePanicReleasesWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		started, release := make(chan struct{}), make(chan struct{})
		panicked := make(chan any, 1)
		calls := 0
		s := &Sampler{last: Observation{Source: SourceQUICGo}, read: func() Readout {
			calls++
			if calls == 1 {
				close(started)
				<-release
				panic("native read failed")
			}
			return Readout{Known: true}
		}}
		go func() {
			defer func() { panicked <- recover() }()
			Prime(s)
		}()
		<-started
		if got := Sample(s); !got.At.IsZero() {
			t.Errorf("sample during prime = %+v", got)
		}
		done := make(chan struct{})
		go func() {
			Prime(s)
			close(done)
		}()
		synctest.Wait()
		close(release)
		synctest.Wait()
		if got := <-panicked; got != "native read failed" {
			t.Errorf("initial panic = %v", got)
		}
		select {
		case <-done:
			if got := Cached(s); !got.Known || calls != 2 || s.firstDone != nil || s.inFlight {
				t.Errorf("recovered sample = %+v, calls = %d", got, calls)
			}
		default:
			t.Fatal("waiting attachment was not released")
		}
	})
}

func TestLossVersionAdvancesOnWithdrawalWithinCounterGeneration(t *testing.T) {
	s := &Sampler{last: Observation{Source: SourceQUICGo}}
	for i, counts := range []Readout{
		{Known: true, Sent: 100, Lost: 1},
		{Known: true, Sent: 200, Lost: 2},
		{Known: true, Sent: 300, Lost: 1},
		{Known: true, Sent: 400, Lost: 2},
	} {
		s.query(func() time.Time { return time.Unix(int64(i+1), 0) }, func() Readout { return counts }, SourceQUICGo)
		if s.last.Generation != 0 {
			t.Fatalf("step %d: changed counter generation: %+v", i, s.last)
		}
		if want := uint64(i / 2); s.last.LossVersion != want {
			t.Fatalf("step %d: version = %d, want %d", i, s.last.LossVersion, want)
		}
		if want := i%2 == 1; (s.last.Interval > 0) != want {
			t.Fatalf("step %d: interval = %v, want presence %v", i, s.last.Interval, want)
		}
	}
}

// A lookup can upgrade the shared sampler after an unknown read started
// but before its result arrives. The stale read cannot publish a timestamp
// that would suppress the new provider's first query.
func TestProviderUpgradeDuringRead(t *testing.T) {
	conn := &testConn{readout: Readout{Sent: 7, Known: true}}
	defer runtime.KeepAlive(conn)
	s := Unknown(conn)
	var complete func()
	first := s.SampleWith(time.Now, func(run func()) { complete = run })
	if complete == nil || first.Source != SourceUnknown {
		t.Fatal("unknown read did not start")
	}
	if For(conn, SourceQUICGo, readTestConn) != s {
		t.Fatal("upgrade replaced the sampler")
	}
	complete()
	if got := Cached(s); !got.At.IsZero() || got.Source != SourceQUICGo || got.ID != first.ID {
		t.Fatalf("stale query changed the upgraded observation: %+v", got)
	}
	Prime(s)
	if got := Cached(s); got.Readout != conn.readout || conn.reads != 1 {
		t.Fatalf("first native sample: %+v, reads %d", got, conn.reads)
	}
}

func TestNativeGapAndRecovery(t *testing.T) {
	for _, source := range []Source{SourceLinuxTCPInfo, SourceDarwinTCPConnectionInfo, SourceQUICGo} {
		t.Run(string(source), func(t *testing.T) {
			s := &Sampler{last: Observation{Source: source}}
			read := func(sec int64, p Readout) Observation {
				s.query(func() time.Time { return time.Unix(sec, 0) }, func() Readout { return p }, source)
				return Cached(s)
			}
			read(1, Readout{Sent: 100, Lost: 0, Known: true})
			old := read(2, Readout{Sent: 110, Lost: 5, Known: true})
			if old.DeltaSent != 10 || old.DeltaLost != 5 {
				t.Fatal(old)
			}
			for sec := int64(3); sec <= 4; sec++ {
				got := read(sec, Readout{})
				if got.Known || got.Interval != 0 || got.LossVersion == old.LossVersion {
					t.Errorf("gap %d: %+v", sec, got)
				}
			}
			base := read(5, Readout{Sent: 120, Lost: 6, Known: true})
			if !base.Known || base.Interval != 0 || base.Generation == old.Generation {
				t.Errorf("recovery: %+v", base)
			}
			got := read(6, Readout{Sent: 130, Lost: 6, Known: true})
			if got.Interval != time.Second || got.DeltaSent != 10 || got.DeltaLost != 0 {
				t.Error(got)
			}
			if idle := read(7, got.Readout); idle != got {
				t.Errorf("idle: %+v", idle)
			}
		})
	}
}

func TestIdleLossCorrection(t *testing.T) {
	s := &Sampler{last: Observation{Source: SourceQUICGo}}
	var samples []Observation
	for i, p := range []Readout{{Sent: 10, Lost: 1, Known: true}, {Sent: 20, Lost: 3, Known: true}, {Sent: 20, Lost: 2, Known: true}, {Sent: 30, Lost: 2, Known: true}} {
		s.query(func() time.Time { return time.Unix(int64(i+1), 0) }, func() Readout { return p }, SourceQUICGo)
		samples = append(samples, Cached(s))
	}
	prior, correction, next := samples[1], samples[2], samples[3]
	if !correction.At.Equal(prior.At) || correction.Lost != 2 || correction.Generation != prior.Generation || correction.LossVersion == prior.LossVersion || correction.Interval != 0 {
		t.Errorf("correction: %+v", correction)
	}
	if next.Interval != 2*time.Second || next.DeltaSent != 10 || next.DeltaLost != 0 {
		t.Errorf("next: %+v", next)
	}
}

func TestNativeReadTimestamp(t *testing.T) {
	now := time.Unix(100, 0)
	s := &Sampler{last: Observation{Source: SourceQUICGo}, read: func() Readout {
		now = now.Add(5 * time.Second)
		return Readout{Sent: 10, Lost: 1, Known: true}
	}}
	s.prime(func() time.Time { return now })
	if got := Cached(s).At; !got.Equal(time.Unix(100, 0)) {
		t.Fatalf("sample time = %v", got)
	}
}

func TestRefreshDoesNotHoldLockWhileReadingClock(t *testing.T) {
	s := &Sampler{read: func() Readout { return Readout{Known: true} }}
	Prime(s)
	s.RefreshWith(func() time.Time {
		if !s.mu.TryLock() {
			t.Error("clock called under cache lock")
		} else {
			s.mu.Unlock()
		}
		return time.Now()
	}, runQuery)
}

// A path is another remote host or another local address or port. What a wildcard
// socket or a NAT changes on the same path is none.
func TestMovedFrom(t *testing.T) {
	at := func(local, remote string) (r Route) {
		if local != "" {
			r.Local = netip.MustParseAddrPort(local)
		}
		if remote != "" {
			r.Remote = netip.MustParseAddrPort(remote)
		}
		return r
	}
	base := at("192.0.2.1:10", "192.0.2.9:443")
	for _, tc := range []struct {
		name string
		to   Route
		want bool
	}{
		{"same", base, false},
		{"mapped form", at("[::ffff:192.0.2.1]:10", "[::ffff:192.0.2.9]:443"), false},
		{"peer port", at("192.0.2.1:10", "192.0.2.9:444"), false},
		{"peer host", at("192.0.2.1:10", "192.0.2.8:443"), true},
		{"local host", at("192.0.2.2:10", "192.0.2.9:443"), true},
		{"local port", at("192.0.2.1:11", "192.0.2.9:443"), true},
		{"wildcard", at("0.0.0.0:10", "192.0.2.9:443"), false},
		{"unknown", at("", ""), false},
	} {
		if got := tc.to.movedFrom(base); got != tc.want {
			t.Errorf("%s: moved %t", tc.name, got)
		}
	}
}
