package zmux

import (
	"bytes"
	"errors"
	"math"
	"reflect"

	"testing"
	"time"

	"github.com/djylb/timeshim"
)

func testCarrierCache(t testing.TB, opts CarrierCacheOptions) *CarrierCache {
	t.Helper()
	cache, err := NewCarrierCache(opts)
	if err != nil {
		t.Fatal(err)
	}
	return cache
}

func TestNextBatchHCarrierCache(t *testing.T) {
	start := time.Unix(1800000000, 0)
	clk := timeshim.NewFake(start)
	backoff := Backoff{Min: 30 * time.Second, Max: 30 * time.Minute}
	cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk), Backoff: backoff})
	report := func(outcome CacheOutcome, samples ...CarrierObservation) {
		t.Helper()
		var sample CarrierObservation
		if len(samples) != 0 {
			sample = samples[0]
		}
		if err := cache.update(CarrierCacheKey{Key: "key", Kind: CarrierByteStream, Variant: "variant"}, outcome, sample); err != nil {
			t.Fatal(err)
		}
	}
	score := func() CarrierScore { return cache.Score("key", CarrierByteStream, "variant") }
	closeTo := func(got, want float64) {
		t.Helper()
		if math.Abs(got-want) > 1e-10 {
			t.Fatalf("score %g, want %g", got, want)
		}
	}
	closeTo(score().Score, .125)
	report(CacheUsable)
	report(CachePerformance, CarrierObservation{At: start, HasRTT: true, RTT: 25 * time.Millisecond, Rate: 2_500_000})
	closeTo(score().Score, (2.0/3)*.25*2)
	clk.Advance(59 * time.Second)
	report(CachePerformance, CarrierObservation{At: start, HasRTT: true, RTT: time.Millisecond})
	if score().Score < .3 {
		t.Fatal("sample expired before its window")
	}
	clk.Advance(time.Second)
	closeTo(score().Score, ((1+decayAge(time.Minute, 6*time.Hour))/(2+decayAge(time.Minute, 6*time.Hour)))*.25)
	for range 3 {
		report(CacheShortDrop)
	}
	until := score().CoolingUntil
	if until.IsZero() {
		t.Fatal("short drops did not cool the candidate")
	}
	if cache.Score("key", CarrierByteStream, "").Attempts != 0 {
		t.Fatal("variants share evidence")
	}
	snapshot, err := cache.Export()
	if err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	restarted := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk), Backoff: backoff})
	if err := restarted.Import(snapshot); err != nil {
		t.Fatal(err)
	}
	got := restarted.Score("key", CarrierByteStream, "variant")
	if got.Attempts != 1 || got.CoolingUntil.Sub(until).Abs() >= time.Millisecond {
		t.Fatalf("restored %+v, want deadline %v", got, until)
	}
	if err := restarted.Import(snapshot); err != nil {
		t.Fatal(err)
	}
	if actual := restarted.Score("key", CarrierByteStream, "variant"); actual != got {
		t.Fatalf("replay changed score from %+v to %+v", got, actual)
	}
	before, _ := restarted.Export()
	for _, entry := range []struct {
		want  error
		input string
	}{{input: `{"entries":[]}`, want: ErrCarrierCacheFormat}, {input: `{"version":2`, want: ErrCarrierCacheFormat}, {input: `{"version":2}`, want: ErrCarrierCacheFormat}} {
		if err := restarted.Import([]byte(entry.input)); !errors.Is(err, entry.want) {
			t.Fatalf("Import(%q) = %v, want %v", entry.input, err, entry.want)
		}
	}
	after, _ := restarted.Export()
	if !bytes.Equal(before, after) {
		t.Fatal("invalid import mutated cache")
	}
}

func TestNextBatchHCachePerformanceAgeAcrossClockRollback(t *testing.T) {
	start := time.Unix(1800000000, 0)
	clock := timeshim.NewFake(start)
	cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clock)})
	if err := cache.update(CarrierCacheKey{Key: "test", Kind: CarrierByteStream}, CachePerformance, CarrierObservation{At: start, HasRTT: true, RTT: time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	clock.Advance(39 * time.Second)
	snapshot, err := cache.Export()
	if err != nil {
		t.Fatal(err)
	}
	clock = timeshim.NewFake(start.Add(-time.Hour))
	restart := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clock)})
	if err := restart.Import(snapshot); err != nil {
		t.Fatal(err)
	}
	clock.Advance(20 * time.Second)
	score := func() float64 { return restart.Score("test", CarrierByteStream, "").Score }
	if score() <= .125 {
		t.Fatal("fresh evidence discarded on restart")
	}
	clock.Advance(time.Second)
	if got := score(); got != .125 {
		t.Fatalf("expired evidence changed the score to %v", got)
	}
}

func TestNextBatchHProtocolEstimatorWindowSurvivesExport(t *testing.T) {
	clock := timeshim.NewFake(time.Unix(1800000000, 0))
	cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clock)})
	observation := CarrierObservation{At: clock.Now(), Rate: 2_500_000, ValidFor: 10 * time.Second}
	if err := cache.update(CarrierCacheKey{Key: "network", Kind: CarrierByteStream}, CachePerformance, observation); err != nil {
		t.Fatal(err)
	}
	clock.Advance(9 * time.Second)
	snapshot, err := cache.Export()
	if err != nil {
		t.Fatal(err)
	}
	restart := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clock)})
	if err := restart.Import(snapshot); err != nil {
		t.Fatal(err)
	}
	if score := restart.Score("network", CarrierByteStream, "").Score; score <= .125 {
		t.Fatalf("fresh rate score %g", score)
	}
	clock.Advance(time.Second)
	if score := restart.Score("network", CarrierByteStream, "").Score; score != .125 {
		t.Fatalf("expired rate score %g", score)
	}
}

func TestCarrierScoreOrderBuckets(t *testing.T) {
	last := 1.0 + 0.4e-9
	next := 1.0 + 0.6e-9
	if carrierScoreOrder(1) != carrierScoreOrder(last) || carrierScoreOrder(last) >= carrierScoreOrder(next) {
		t.Fatal("incorrect D160 score bucket boundary")
	}
	if carrierScoreOrder(math.Copysign(0, -1)) != carrierScoreOrder(0) {
		t.Fatal("zero representations sort differently")
	}
	// Above 2^23 adjacent scores keep their order: scaling them by 1e9
	// would round both to one value.
	big := 1.0000000000000013e+07
	if carrierScoreOrder(big) >= carrierScoreOrder(math.Nextafter(big, math.Inf(1))) {
		t.Fatal("adjacent large scores share a bucket")
	}
	if carrierScoreOrder(1<<23-1) >= carrierScoreOrder(1<<23) {
		t.Fatal("bucket order breaks at 2^23")
	}
}

func TestCarrierReportSourceAppliesEachSequenceOnce(t *testing.T) {
	clock := timeshim.NewFake(time.Unix(1800000000, 0))
	cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clock)})
	source, err := cache.RegisterReportSource("key", CarrierByteStream, "variant")
	if err != nil {
		t.Fatal(err)
	}
	copyOfSource := source
	if applied, err := source.Report(5, CacheFailed, CarrierObservation{At: clock.Now().Add(time.Second)}); applied || !errors.Is(err, ErrCarrierCacheValue) {
		t.Fatalf("invalid report = %v, %v", applied, err)
	}
	if applied, err := source.Report(5, CacheFailed, CarrierObservation{}); !applied || err != nil {
		t.Fatalf("first report = %v, %v", applied, err)
	}
	if applied, err := copyOfSource.Report(5, CacheFailed, CarrierObservation{}); applied || err != nil {
		t.Fatalf("replayed report = %v, %v", applied, err)
	}
	if got := cache.Score("key", CarrierByteStream, "variant"); got.Attempts != 1 || got.CooldownLevel != 1 {
		t.Fatalf("score after replay: %+v", got)
	}
}

func TestCarrierCacheOptionsAreValidatedAndFrozen(t *testing.T) {
	weights := map[CarrierKind]float64{CarrierQUIC: 2}
	options := CarrierCacheOptions{KindPriors: weights}
	cache := testCarrierCache(t, options)
	weights[CarrierQUIC] = 3
	options.Backoff = Backoff{Min: -1}
	if got := cache.Score("route", CarrierQUIC, "").Score; got != 0.25 {
		t.Fatalf("score with frozen prior = %g, want .25", got)
	}
	if _, err := NewCarrierCache(options); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("invalid configuration at construction: %v", err)
	}
	var defaults CarrierCache
	if got := defaults.Score("route", CarrierQUIC, "").Score; got != 0.125 {
		t.Fatalf("zero cache score = %g, want .125", got)
	}
}

func TestCarrierCacheIgnoresSnapshotVersion(t *testing.T) {
	cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(timeshim.NewFake(evictionStart))})
	row := snapshotRow("key", evictionStart)
	valid := snapshotDoc(t, row)
	old := append([]byte(`{"version":2,`), valid[1:]...)
	if err := cache.Import(old); err != nil {
		t.Fatal(err)
	}
	export, err := cache.Export()
	if err != nil || bytes.Contains(export, []byte(`"version"`)) || !bytes.Contains(export, []byte(`"key":"key"`)) {
		t.Fatalf("export after import: %s, %v", export, err)
	}
}

func TestCarrierCacheDefaultParams(t *testing.T) {
	got, err := (CarrierCacheOptions{}).compile()
	if err != nil || !reflect.DeepEqual(got, defaultCacheParams) {
		t.Fatalf("compile default options: %+v, %v", got, err)
	}
	if got.halfLife != 6*time.Hour || got.dropWindow != time.Minute ||
		got.performanceWindow != time.Minute || got.healthReset != 10*time.Minute ||
		got.backoff != (ResolvedBackoff{Min: DefaultMinBackoff, Max: 6 * time.Hour, Jitter: DefaultBackoffJitter}) ||
		got.maxEntries != DefaultCarrierCacheEntries || got.maxImportBytes != DefaultCarrierCacheImportBytes ||
		got.maxImportEntries != DefaultCarrierCacheImportEntries {
		t.Fatalf("unexpected default parameters: %+v", got)
	}
}

func TestCarrierCacheZeroRTT(t *testing.T) {
	clk := timeshim.NewFake(time.Unix(1800000000, 0))
	cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clk)})
	key := CarrierCacheKey{Key: "zero", Kind: CarrierByteStream}
	if err := cache.update(key, CachePerformance, CarrierObservation{HasRTT: true}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(time.Second)
	if err := cache.update(key, CachePerformance, CarrierObservation{Rate: 1}); err != nil {
		t.Fatal(err)
	}
	if rtt := cache.Score(key.Key, key.Kind, key.Variant).RTT; rtt.Value != 0 || rtt.At.IsZero() || rtt.Age != time.Second {
		t.Fatalf("zero RTT evidence: %+v", rtt)
	}
}

func TestCarrierCacheQuantizesScoreRTT(t *testing.T) {
	clock := timeshim.NewFake(time.Unix(1800000000, 0))
	bucket := func(d time.Duration) time.Duration { return d.Round(10 * time.Millisecond) }
	score := func(q func(time.Duration) time.Duration, rtt time.Duration) CarrierScore {
		cache := testCarrierCache(t, CarrierCacheOptions{ClockDomain: NewClockDomain(clock), QuantizeRTT: q})
		source, err := cache.RegisterReportSource("key", CarrierByteStream, "")
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := source.Report(1, CachePerformance, CarrierObservation{HasRTT: true, RTT: rtt, ValidFor: time.Minute}); !ok || err != nil {
			t.Fatalf("report = %v, %v", ok, err)
		}
		return cache.Score("key", CarrierByteStream, "")
	}
	if a, b := score(bucket, 61*time.Millisecond), score(bucket, 59*time.Millisecond); a.Score != b.Score {
		t.Fatalf("quantized scores differ: %g vs %g", a.Score, b.Score)
	}
	if a, b := score(nil, 61*time.Millisecond), score(nil, 59*time.Millisecond); a.Score == b.Score {
		t.Fatal("unquantized scores should differ")
	}
	if s := score(bucket, 61*time.Millisecond); s.RTT.Value != (61 * time.Millisecond).Seconds() {
		t.Fatalf("evidence was quantized: %g", s.RTT.Value)
	}
}
