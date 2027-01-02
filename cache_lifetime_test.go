package zmux

import (
	"errors"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func lifetimeCache(t *testing.T) (*CarrierCache, *timeshim.Fake) {
	t.Helper()
	clk := timeshim.NewFake(time.Unix(1800000000, 0))
	return testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk), Backoff: Backoff{Jitter: Set(0.0)}}), clk
}

func recordLifetime(t *testing.T, cc *CarrierCache, outcome CacheOutcome, at time.Time) {
	t.Helper()
	if err := cc.update(ek("shared"), outcome, CarrierObservation{At: at}); err != nil {
		t.Fatal(err)
	}
}

func lifetimeSnapshot(t *testing.T, cc *CarrierCache) []byte {
	t.Helper()
	data, err := cc.Export()
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestOrdinaryQuietInterval(t *testing.T) {
	for _, tc := range []struct {
		name          string
		before, after time.Duration
		level         int64
		wait          time.Duration
	}{
		{"continuous", 0, 6*time.Hour + 10*time.Minute - time.Nanosecond, 2, 6 * time.Hour},
		{"boundary", 0, 6*time.Hour + 10*time.Minute, 1, time.Second},
		{"idle", 0, 180 * 24 * time.Hour, 1, time.Second},
		{"restart", time.Minute, 180 * 24 * time.Hour, 1, time.Second},
		{"restartAfterWait", 6*time.Hour + 9*time.Minute, time.Minute, 1, time.Second},
		{"exportAfterIdle", 180 * 24 * time.Hour, 0, 1, time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cc, clk := lifetimeCache(t)
			recordLifetime(t, cc, CacheRejected, clk.Now())
			var data []byte
			if tc.before > 0 {
				clk.Advance(tc.before)
				data = lifetimeSnapshot(t, cc)
			}
			clk.Advance(tc.after)
			if data != nil {
				cc = testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk), Backoff: Backoff{Jitter: Set(0.0)}})
				if err := cc.Import(data); err != nil {
					t.Fatal(err)
				}
			}
			recordLifetime(t, cc, CacheFailed, clk.Now())
			s := cc.Score("shared", CarrierByteStream, "")
			if s.CooldownLevel != tc.level || s.CoolingUntil.Sub(clk.Now()) != tc.wait {
				t.Fatalf("level %d wait %v, want %d %v", s.CooldownLevel, s.CoolingUntil.Sub(clk.Now()), tc.level, tc.wait)
			}
		})
	}
}

func TestSharedQuietIntervalKeepsIndependentGates(t *testing.T) {
	cc, clk := lifetimeCache(t)
	k := ek("shared")
	a, b := new(Conn), new(Conn)
	cc.setRecoveryDemand(a, k, true)
	cc.setRecoveryDemand(b, k, true)
	defer cc.setRecoveryDemand(a, k, false)
	defer cc.setRecoveryDemand(b, k, false)
	cc.advanceRecovery(k, cc.clockDomain.clockSource().Now(), nil)
	if err := cc.applyFeedback(k, CacheRejected, CarrierObservation{}, cacheFeedback{retry: 24 * time.Hour}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Hour)
	if s := cc.Score("shared", CarrierByteStream, ""); s.CoolingUntil.Sub(clk.Now()) != 5*time.Hour {
		t.Fatalf("lost wait %+v", s)
	}
	clk.Advance(6 * time.Hour)
	for _, cause := range []AttemptCause{AttemptGrowth, AttemptRecovery} {
		if wake, err := cc.admissible(k, cause, b, time.Time{}); !errors.Is(err, ErrPeerRetry) || wake.Sub(clk.Now()) != 17*time.Hour {
			t.Fatalf("peer gate %v %v", wake, err)
		}
	}
	if s := cc.Score("shared", CarrierByteStream, ""); s.CooldownLevel != 0 || s.Recovery.Advances != 1 || cc.RetryMetrics("shared", CarrierByteStream, "").Elapsed != nil {
		t.Fatalf("level %d recovery %d", s.CooldownLevel, s.Recovery.Advances)
	}
}

func TestAffinityFaultClock(t *testing.T) {
	for _, mode := range []string{"host", "health", "natural", "rollback"} {
		t.Run(mode, func(t *testing.T) {
			cc, clk := lifetimeCache(t)
			k := ek("shared")
			start := clk.Now()
			recordLifetime(t, cc, CacheRejected, start)
			want := start
			switch mode {
			case "host":
				cc.ResetCooldowns()
			case "health":
				clk.Advance(10 * time.Minute)
				if err := cc.update(k, CacheRecovered, CarrierObservation{Duration: 10 * time.Minute}); err != nil {
					t.Fatal(err)
				}
			case "natural":
				clk.Advance(6*time.Hour + time.Minute)
				want = start.Add(6 * time.Hour)
			case "rollback":
				cc.ResetCooldown("shared", CarrierByteStream, "")
				clk.Advance(time.Minute)
				j := newOutageJournal(cc)
				if err := cc.applyFeedback(k, CacheLateDrop, CarrierObservation{}, cacheFeedback{journal: j}); err != nil {
					t.Fatal(err)
				}
				j.suspend()
				j.retract()
			}
			if got := cc.faultRetryAt(k); !got.Equal(want) {
				t.Fatalf("return hold starts at %v, want %v", got.Sub(start), want.Sub(start))
			}
		})
	}
}

func TestUpgradeRequiresRecentSuccesses(t *testing.T) {
	for _, restart := range []bool{false, true} {
		cc, clk := lifetimeCache(t)
		check := func(want bool) {
			t.Helper()
			s := cc.Score("shared", CarrierByteStream, "")
			if passesUpgradeGate(s, 1.25/12) != want {
				t.Errorf("restart=%v attempts=%d success=%g score=%g want eligible=%v", restart, s.Attempts, s.SuccessWeight, s.UpgradeScore, want)
			}
		}
		start := clk.Now()
		for range 3 {
			recordLifetime(t, cc, CacheUsable, start)
		}
		data := lifetimeSnapshot(t, cc)
		clk.Advance(time.Minute)
		if restart {
			cc = testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk)})
			if err := cc.Import(data); err != nil {
				t.Fatal(err)
			}
		}
		check(true)
		clk.Advance(180 * 24 * time.Hour)
		check(false)
		recordLifetime(t, cc, CacheSurvived, clk.Now())
		recordLifetime(t, cc, CacheUsable, clk.Now())
		recordLifetime(t, cc, CacheUsable, clk.Now())
		recordLifetime(t, cc, CacheUsable, start)
		check(false)
		recordLifetime(t, cc, CacheUsable, clk.Now())
		check(true)
		clk.Advance(cc.config().halfLife)
		check(false)
	}
}

func TestCacheEvidenceWakesSharers(t *testing.T) {
	cc, clk := lifetimeCache(t)
	check := func(update func()) {
		t.Helper()
		changed := cc.watch()
		update()
		select {
		case <-changed:
		default:
			t.Error("cache watcher missed update")
		}
	}
	check(func() { recordLifetime(t, cc, CacheUsable, clk.Now()) })
	check(func() { recordLifetime(t, cc, CacheFailed, clk.Now()) })
	data := lifetimeSnapshot(t, cc)
	cc, _ = lifetimeCache(t)
	check(func() {
		if err := cc.Import(data); err != nil {
			t.Fatal(err)
		}
	})
}

func TestCacheQuantizerRunsUnlocked(t *testing.T) {
	var cc *CarrierCache
	cc = testCarrierCache(t, CarrierCacheOptions{QuantizeRTT: func(rtt time.Duration) time.Duration {
		if !cc.mu.TryLock() {
			t.Error("quantizer runs under cache lock")
		} else {
			cc.mu.Unlock()
		}
		return rtt
	}})
	if err := cc.update(ek("shared"), CachePerformance, CarrierObservation{HasRTT: true, RTT: time.Second}); err != nil {
		t.Fatal(err)
	}
	cc.Score("shared", CarrierByteStream, "")
}

func TestQuietReadDoesNotRefreshRetention(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1800000000, 0))
	cc := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk), MaxAge: time.Hour})
	recordLifetime(t, cc, CacheFailed, clk.Now())
	clk.Advance(2 * time.Hour)
	if s := cc.Score("shared", CarrierByteStream, ""); s.Attempts != 0 {
		t.Fatalf("quiet read revived %d attempts", s.Attempts)
	}
}

func TestImportedQuietTimeUsesSample(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1800000000, 0))
	samples := make(chan float64, 1)
	samples <- 0
	opts := CarrierCacheOptions{ClockDomain: NewClockDomain(clk), OrdinarySamples: samples}
	cc := testCarrierCache(t, opts)
	recordLifetime(t, cc, CacheRejected, clk.Now())
	clk.Advance(4*time.Hour + 48*time.Minute + 9*time.Minute)
	data := lifetimeSnapshot(t, cc)
	cc = testCarrierCache(t, opts)
	if err := cc.Import(data); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Minute - time.Nanosecond)
	if s := cc.Score("shared", CarrierByteStream, ""); s.CooldownLevel != 1 {
		t.Fatal("early reset")
	}
	clk.Advance(time.Nanosecond)
	if s := cc.Score("shared", CarrierByteStream, ""); s.CooldownLevel != 0 {
		t.Fatal("missed reset")
	}
}

func TestUpgradeRejectsAttemptsAndExpiredImports(t *testing.T) {
	cc, clk := lifetimeCache(t)
	for range 3 {
		recordLifetime(t, cc, CacheFailed, clk.Now())
	}
	if passesUpgradeGate(cc.Score("shared", CarrierByteStream, ""), 0) {
		t.Fatal("failed attempts qualified")
	}
	for range 3 {
		recordLifetime(t, cc, CacheUsable, clk.Now())
	}
	data := lifetimeSnapshot(t, cc)
	clk.Advance(6 * time.Hour)
	cc = testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk)})
	if err := cc.Import(data); err != nil {
		t.Fatal(err)
	}
	s := cc.Score("shared", CarrierByteStream, "")
	if s.Attempts != 6 || passesUpgradeGate(s, 0) {
		t.Fatalf("expired import %+v", s)
	}
}

func TestCacheLifetimeImportValidation(t *testing.T) {
	for _, ages := range [][]time.Duration{{-1}, {time.Second, 0}, {0, 0, 0, 0}} {
		cc, _ := lifetimeCache(t)
		row := snapshotRow("bad", evictionStart)
		row.History.Attempts = 4
		row.SuccessAges = ages
		if err := cc.Import(snapshotDoc(t, snapshotRow("good", evictionStart), row)); !errors.Is(err, ErrCarrierCacheValue) || cc.Stats().Entries != 0 {
			t.Fatalf("ages %v: %v", ages, err)
		}
	}
}
