package zmux

import (
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

// TestRecoveryCadenceCapAndIsolation locks the recovery cadence nps relies
// on: full-jitter doubling from 1 s capped at 60 s, independent of score
// cooling, and never carried by Export/Import (audit item 2).
func TestRecoveryCadenceCapAndIsolation(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1800000000, 0))
	samples := make(chan float64, 16)
	for range cap(samples) {
		samples <- 1
	}
	cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk), RecoverySamples: samples})
	key := CarrierCacheKey{Key: "key", Kind: CarrierRaw}
	if err := cache.update(key, CacheUsable, CarrierObservation{}); err != nil {
		t.Fatal(err)
	}
	demand := &Conn{}
	cache.setRecoveryDemand(demand, key, true)
	s := time.Second
	want := []time.Duration{s, 2 * s, 4 * s, 8 * s, 16 * s, 32 * s, 60 * s, 60 * s}
	for i, w := range want {
		if i == 3 {
			before := cache.Score(key.Key, key.Kind, "").Recovery
			for range 3 {
				if err := cache.update(key, CacheShortDrop, CarrierObservation{}); err != nil {
					t.Fatal(err)
				}
			}
			if err := cache.update(key, CacheRecovered, CarrierObservation{}); err != nil {
				t.Fatal(err)
			}
			if got := cache.Score(key.Key, key.Kind, ""); got.Recovery != before {
				t.Fatalf("score cooling moved the recovery cadence: %+v, was %+v", got.Recovery, before)
			}
		}
		cache.advanceRecovery(key, nil)
		r := cache.Score(key.Key, key.Kind, "").Recovery
		if r.Nominal != w || r.Sampled != w || !r.RetryAt.Equal(clk.Now().Add(r.Sampled)) || r.Advances != uint64(i+1) {
			t.Fatalf("failure %d: %+v, want nominal %v", i+1, r, w)
		}
	}
	data, err := cache.Export()
	if err != nil {
		t.Fatal(err)
	}
	fresh := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk)})
	if err := fresh.Import(data); err != nil {
		t.Fatal(err)
	}
	if r := fresh.Score(key.Key, key.Kind, "").Recovery; r != (RecoveryCadence{}) {
		t.Fatalf("recovery cadence survived Export/Import: %+v", r)
	}
	cache.setRecoveryDemand(demand, key, false)
	if r := cache.Score(key.Key, key.Kind, "").Recovery; r != (RecoveryCadence{}) {
		t.Fatalf("cadence outlived its last demand: %+v", r)
	}
}
