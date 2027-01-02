package zmux

import (
	"math"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func retentionCache(t *testing.T, opts CarrierCacheOptions) (*CarrierCache, *timeshim.Fake) {
	t.Helper()
	clk := timeshim.NewFake(evictionStart)
	opts.ClockDomain = NewClockDomain(clk)
	cc := testCarrierCache(t, opts)
	t.Cleanup(func() { checkPinInvariant(t, cc) })
	return cc, clk
}

func TestCacheMaxAgeRemovesThroughEvictionExit(t *testing.T) {
	cc, clk := retentionCache(t, CarrierCacheOptions{MaxAge: time.Minute})
	sub := cc.CooldownEvents(0)
	defer sub.Close()
	report(t, cc, ek("A"), CacheUsable)
	clk.Advance(61 * time.Second)
	report(t, cc, ek("B"), CacheUsable)
	wantEvicted(t, cc, "A")
	wantResident(t, cc, "B")
	if s := cc.Stats(); s != (CarrierCacheStats{Entries: 1, Evictions: 1}) {
		t.Fatalf("stats %+v", s)
	}
	if ev := evictedEvents(drain(sub)); len(ev) != 0 {
		t.Fatalf("expired entry published %v", ev)
	}
}

func TestCacheMinWeightRemovesLightEntries(t *testing.T) {
	cc, clk := retentionCache(t, CarrierCacheOptions{MinWeight: 0.75, HalfLife: time.Hour})
	report(t, cc, ek("A"), CacheUsable)
	clk.Advance(time.Hour) // A decays to weight 0.5
	report(t, cc, ek("B"), CacheUsable)
	wantEvicted(t, cc, "A")
	wantResident(t, cc, "B")
	if s := cc.Stats(); s.Evictions != 1 {
		t.Fatalf("stats %+v", s)
	}
}

func TestCacheRetentionKeepsActiveEntries(t *testing.T) {
	opts := CarrierCacheOptions{MaxAge: time.Minute, MinWeight: 10}
	t.Run("cooling", func(t *testing.T) {
		cc, clk := retentionCache(t, opts)
		report(t, cc, ek("A"), CacheFailed) // one-hour cooldown
		clk.Advance(2 * time.Minute)
		report(t, cc, ek("B"), CacheUsable)
		wantResident(t, cc, "A")
	})
	t.Run("in flight", func(t *testing.T) {
		cc, clk := retentionCache(t, opts)
		report(t, cc, ek("A"), CacheUsable)
		r, _, err := cc.admitChecked(ek("A"), AttemptGrowth, nil, time.Time{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		clk.Advance(2 * time.Minute)
		report(t, cc, ek("B"), CacheUsable)
		wantResident(t, cc, "A")
		r.release()
	})
	t.Run("demand", func(t *testing.T) {
		cc, clk := retentionCache(t, opts)
		report(t, cc, ek("A"), CacheUsable)
		c := new(Conn)
		cc.setRecoveryDemand(c, ek("A"), true)
		clk.Advance(2 * time.Minute)
		report(t, cc, ek("B"), CacheUsable)
		wantResident(t, cc, "A")
		cc.setRecoveryDemand(c, ek("A"), false)
	})
}

func TestCacheRetentionDefaultsKeepEverything(t *testing.T) {
	cc, clk := retentionCache(t, CarrierCacheOptions{})
	report(t, cc, ek("A"), CacheUsable)
	clk.Advance(1000 * time.Hour)
	report(t, cc, ek("B"), CacheUsable)
	wantResident(t, cc, "AB")
	if s := cc.Stats(); s.Evictions != 0 {
		t.Fatalf("stats %+v", s)
	}
}

func TestCacheImportAppliesRetention(t *testing.T) {
	cc, _ := retentionCache(t, CarrierCacheOptions{MaxAge: time.Hour})
	old := snapshotRow("A", evictionStart.Add(-2*time.Hour))
	old.History.AgeNS = 2 * time.Hour
	if err := cc.Import(snapshotDoc(t, old, snapshotRow("B", evictionStart))); err != nil {
		t.Fatal(err)
	}
	wantEvicted(t, cc, "A")
	wantResident(t, cc, "B")
	if s := cc.Stats(); s != (CarrierCacheStats{Entries: 1, Evictions: 1}) {
		t.Fatalf("stats %+v", s)
	}
}

func TestCacheOptionValidation(t *testing.T) {
	for _, o := range []CarrierCacheOptions{{MaxAge: -1}, {MinWeight: -1}, {MinWeight: math.NaN()}, {MinWeight: math.Inf(1)},
		{ShortDropWindow: 1}, {ShortDropCount: 1}, {ShortDropCooldown: 1}} {
		if _, err := NewCarrierCache(o); err == nil {
			t.Fatalf("%+v accepted", o)
		}
	}
}

// Retention removes an expired entry as never seen, with its last fault: a
// later return hold sees no fault for the key.
func TestCacheRetentionDropsLastFault(t *testing.T) {
	cc, clk := retentionCache(t, CarrierCacheOptions{MaxAge: time.Hour, Backoff: Backoff{Min: time.Second, Max: time.Second}})
	report(t, cc, ek("A"), CacheFailed)
	if cc.faultRetryAt(ek("A")).IsZero() {
		t.Fatal("fault not recorded")
	}
	clk.Advance(2 * time.Hour)
	report(t, cc, ek("B"), CacheUsable)
	wantEvicted(t, cc, "A")
	if at := cc.faultRetryAt(ek("A")); !at.IsZero() {
		t.Fatalf("evicted entry kept its last fault %v", at)
	}
}
