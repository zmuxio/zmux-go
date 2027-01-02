package zmux

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/djylb/timeshim"
)

var evictionStart = time.Unix(1800000000, 0)

func evictionCache(t *testing.T, opts CarrierCacheOptions) *CarrierCache {
	t.Helper()
	clk := timeshim.NewFake(evictionStart)
	opts.ClockDomain = NewClockDomain(clk)
	cc := testCarrierCache(t, opts)
	t.Cleanup(func() { checkPinInvariant(t, cc) })
	return cc
}

func ek(name string) CarrierCacheKey { return CarrierCacheKey{Key: name, Kind: CarrierByteStream} }

// checkPinInvariant asserts that an entry is in the LRU order exactly when
// it is not pinned, and that the order is consistent.
func checkPinInvariant(t *testing.T, cc *CarrierCache) {
	t.Helper()
	cc.mu.Lock()
	defer cc.mu.Unlock()
	n := 0
	var prev *cacheEntry
	for e := cc.lruHead; e != nil; e = e.next {
		if e.prev != prev || cc.m[e.key] != e || !e.linked {
			t.Fatalf("corrupt LRU at %v", e.key)
		}
		prev = e
		n++
	}
	if prev != cc.lruTail || n != cc.lruLen {
		t.Fatalf("LRU length %d, recorded %d", n, cc.lruLen)
	}
	for k, e := range cc.m {
		if e.linked == e.pinned() || e.key != k {
			t.Fatalf("%v linked=%v pinned=%v", k, e.linked, e.pinned())
		}
	}
}

func report(t *testing.T, cc *CarrierCache, k CarrierCacheKey, o CacheOutcome) {
	t.Helper()
	hour := func(ResolvedBackoff, time.Duration) time.Duration { return time.Hour }
	if err := cc.updateWithWait(k, o, CarrierObservation{}, cacheFeedback{}, hour); err != nil {
		t.Fatal(err)
	}
}

func resident(cc *CarrierCache, name string) bool {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	return cc.m[ek(name)] != nil
}

func wantResident(t *testing.T, cc *CarrierCache, names string) {
	t.Helper()
	for _, r := range names {
		if !resident(cc, string(r)) {
			t.Fatalf("%c evicted", r)
		}
	}
}

func wantEvicted(t *testing.T, cc *CarrierCache, names string) {
	t.Helper()
	for _, r := range names {
		if resident(cc, string(r)) {
			t.Fatalf("%c resident", r)
		}
	}
}

func drain(sub *CooldownSubscription) []CooldownEvent {
	var out []CooldownEvent
	for {
		select {
		case e := <-sub.Events():
			out = append(out, e)
		default:
			return out
		}
	}
}

func evictedEvents(events []CooldownEvent) []CarrierEvicted {
	var out []CarrierEvicted
	for _, e := range events {
		if v, ok := e.(CarrierEvicted); ok {
			out = append(out, v)
		}
	}
	return out
}

// E1, E14.
func TestCacheEvictsLeastRecentlyUsed(t *testing.T) {
	cc := evictionCache(t, CarrierCacheOptions{MaxEntries: 3})
	sub := cc.CooldownEvents(0)
	defer sub.Close()
	for _, n := range "ABCD" {
		report(t, cc, ek(string(n)), CacheUsable)
	}
	wantEvicted(t, cc, "A")
	wantResident(t, cc, "BCD")
	if s := cc.Stats(); s != (CarrierCacheStats{Entries: 3, Evictions: 1}) {
		t.Fatalf("stats %+v", s)
	}
	if ev := evictedEvents(drain(sub)); len(ev) != 0 {
		t.Fatalf("uncooled eviction published %v", ev)
	}
}

// E2, E3, E13.
func TestCacheUseDefinition(t *testing.T) {
	for _, tc := range []struct {
		name, evicted string
		use           func(*CarrierCache)
	}{
		{"score", "B", func(cc *CarrierCache) { cc.Score("A", CarrierByteStream, "") }},
		{"internal scoring", "B", func(cc *CarrierCache) {
			cc.mu.Lock()
			cc.scoreLocked(ek("A"), cc.config(), cc.nowLocked())
			cc.scoreLocked(ek("missing"), cc.config(), cc.nowLocked())
			cc.mu.Unlock()
		}},
		{"retry metrics", "A", func(cc *CarrierCache) { cc.RetryMetrics("A", CarrierByteStream, "") }},
		{"export", "A", func(cc *CarrierCache) {
			if _, err := cc.Export(); err != nil {
				panic(err)
			}
		}},
		{"reset cooldown", "A", func(cc *CarrierCache) { cc.ResetCooldown("A", CarrierByteStream, ""); cc.ResetCooldowns() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cc := evictionCache(t, CarrierCacheOptions{MaxEntries: 3})
			for _, n := range "ABC" {
				report(t, cc, ek(string(n)), CacheUsable)
			}
			tc.use(cc)
			cc.Score("E", CarrierByteStream, "")
			if s := cc.Stats(); s.Entries != 3 {
				t.Fatalf("scoring created an entry: %+v", s)
			}
			report(t, cc, ek("D"), CacheUsable)
			wantEvicted(t, cc, tc.evicted)
		})
	}
}

// E4, E14.
func TestCacheEvictedCoolingKeyIsFresh(t *testing.T) {
	cc := evictionCache(t, CarrierCacheOptions{MaxEntries: 2})
	sub := cc.CooldownEvents(0)
	defer sub.Close()
	report(t, cc, ek("A"), CacheFailed)
	retry := cc.Score("A", CarrierByteStream, "").CoolingUntil
	if retry.IsZero() {
		t.Fatal("A is not cooling")
	}
	drain(sub)
	report(t, cc, ek("B"), CacheUsable)
	report(t, cc, ek("C"), CacheUsable)
	ev := evictedEvents(drain(sub))
	if len(ev) != 1 || ev[0] != (CarrierEvicted{Key: ek("A"), EvictedAt: evictionStart, Level: 1, RetryAt: retry}) {
		t.Fatalf("events %+v", ev)
	}
	if got, want := cc.Score("A", CarrierByteStream, ""), cacheScore(nil, cc.config(), evictionStart); got.Score != want.Score || !got.CoolingUntil.IsZero() || got.CooldownLevel != 0 {
		t.Fatalf("score %+v", got)
	}
	if m := cc.RetryMetrics("A", CarrierByteStream, ""); m.Faults != 0 || m.Elapsed != nil {
		t.Fatalf("metrics %+v", m)
	}
	r, _, err := cc.admitChecked(ek("A"), AttemptGrowth, nil, time.Time{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	r.release()
}

// E5.
func TestCachePinnedEntriesSurvive(t *testing.T) {
	fill := func(t *testing.T) *CarrierCache {
		t.Helper()
		cc := evictionCache(t, CarrierCacheOptions{MaxEntries: 3})
		for _, n := range "ABC" {
			report(t, cc, ek(string(n)), CacheUsable)
		}
		return cc
	}
	t.Run("in flight", func(t *testing.T) {
		cc := fill(t)
		r, _, err := cc.admitChecked(ek("A"), AttemptGrowth, nil, time.Time{}, nil)
		if err != nil {
			t.Fatal(err)
		}
		report(t, cc, ek("D"), CacheUsable)
		wantEvicted(t, cc, "B")
		wantResident(t, cc, "ACD")
		r.release()
	})
	t.Run("all pinned", func(t *testing.T) {
		cc := fill(t)
		var rs []keyReservation
		for _, n := range "ABC" {
			r, _, err := cc.admitChecked(ek(string(n)), AttemptGrowth, nil, time.Time{}, nil)
			if err != nil {
				t.Fatal(err)
			}
			rs = append(rs, r)
		}
		report(t, cc, ek("D"), CacheUsable)
		if s := cc.Stats(); s.Entries != 4 || s.Pinned != 3 {
			t.Fatalf("stats %+v", s)
		}
		rs[1].release() // B unpins at the most recently used end
		if s := cc.Stats(); s.Entries != 3 {
			t.Fatalf("stats %+v", s)
		}
		wantEvicted(t, cc, "D")
		rs[0].release()
		rs[2].release()
		wantResident(t, cc, "ABC")
	})
	t.Run("recovery demand", func(t *testing.T) {
		cc := fill(t)
		c := new(Conn)
		cc.setRecoveryDemand(c, ek("A"), true)
		report(t, cc, ek("B"), CacheUsable)
		report(t, cc, ek("C"), CacheUsable)
		report(t, cc, ek("D"), CacheUsable)
		wantEvicted(t, cc, "B")
		wantResident(t, cc, "ACD")
		if s := cc.Stats(); s.Entries != 3 || s.Pinned != 1 {
			t.Fatalf("stats %+v", s)
		}
		cc.setRecoveryDemand(c, ek("A"), false)
		report(t, cc, ek("E"), CacheUsable)
		wantEvicted(t, cc, "BC")
	})
	t.Run("healthy member", func(t *testing.T) {
		cc := fill(t)
		m := &memberFeedback{key: ek("A")}
		cc.observeHealthyMember(m, evictionStart, true)
		report(t, cc, ek("B"), CacheUsable)
		report(t, cc, ek("C"), CacheUsable)
		report(t, cc, ek("D"), CacheUsable)
		wantResident(t, cc, "ACD")
		cc.observeHealthyMember(m, evictionStart, false)
		report(t, cc, ek("E"), CacheUsable)
		report(t, cc, ek("F"), CacheUsable)
		wantEvicted(t, cc, "C")
		wantResident(t, cc, "AEF")
	})
}

// E6.
func TestCacheJournalSettlesOnlyItsEntry(t *testing.T) {
	for _, settle := range []string{"commit", "retract"} {
		t.Run(settle, func(t *testing.T) {
			cc := evictionCache(t, CarrierCacheOptions{MaxEntries: 1})
			j := newOutageJournal(cc)
			j.suspend()
			wait := func(ResolvedBackoff, time.Duration) time.Duration { return time.Hour }
			if err := cc.updateWithWait(ek("A"), CacheFailed, CarrierObservation{}, cacheFeedback{journal: j}, wait); err != nil {
				t.Fatal(err)
			}
			report(t, cc, ek("B"), CacheUsable)
			wantEvicted(t, cc, "A")
			report(t, cc, ek("A"), CacheFailed) // a fresh entry with its own round
			before := cc.Score("A", CarrierByteStream, "")
			if settle == "commit" {
				j.commit()
			} else {
				j.retract()
			}
			after := cc.Score("A", CarrierByteStream, "")
			if after.CooldownLevel != before.CooldownLevel || after.Attempts != before.Attempts || after.CooldownLevel != 1 {
				t.Fatalf("journal touched the new entry: before %+v after %+v", before, after)
			}
		})
	}
}

func snapshotDoc(t *testing.T, rows ...cacheSnapshotEntry) []byte {
	t.Helper()
	data, err := json.Marshal(cacheSnapshot{ExportedAt: evictionStart, Entries: rows})
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func snapshotRow(name string, at time.Time) cacheSnapshotEntry {
	return cacheSnapshotEntry{Key: name, Kind: CarrierByteStream.String(),
		History: cacheHistory{cachePoint: cachePoint{At: at}, Attempts: 1, Success: 1}}
}

// E7.
func TestCacheImportTruncation(t *testing.T) {
	t1, t2, t3 := evictionStart.Add(-3*time.Hour), evictionStart.Add(-2*time.Hour), evictionStart.Add(-time.Hour)
	t.Run("newest evidence kept", func(t *testing.T) {
		cc := evictionCache(t, CarrierCacheOptions{MaxEntries: 2})
		sub := cc.CooldownEvents(0)
		defer sub.Close()
		row := snapshotRow("A", t1)
		row.Cooling.At, row.Cooling.Level, row.Cooling.NominalMS = t1, 1, 1000
		if err := cc.Import(snapshotDoc(t, snapshotRow("C", t3), row, snapshotRow("B", t2))); err != nil {
			t.Fatal(err)
		}
		wantEvicted(t, cc, "A")
		wantResident(t, cc, "BC")
		if s := cc.Stats(); s != (CarrierCacheStats{Entries: 2, ImportTruncated: 1}) {
			t.Fatalf("stats %+v", s)
		}
		if ev := drain(sub); len(ev) != 0 {
			t.Fatalf("events %v", ev)
		}
		// Imported entries are colder than local use, newest evidence last.
		report(t, cc, ek("D"), CacheUsable)
		wantEvicted(t, cc, "B")
	})
	t.Run("ties by key order", func(t *testing.T) {
		cc := evictionCache(t, CarrierCacheOptions{MaxEntries: 1})
		if err := cc.Import(snapshotDoc(t, snapshotRow("B", t1), snapshotRow("A", t1))); err != nil {
			t.Fatal(err)
		}
		wantResident(t, cc, "B")
		wantEvicted(t, cc, "A")
	})
	t.Run("local entries kept", func(t *testing.T) {
		cc := evictionCache(t, CarrierCacheOptions{MaxEntries: 2})
		report(t, cc, ek("A"), CacheUsable)
		if err := cc.Import(snapshotDoc(t, snapshotRow("B", t2), snapshotRow("C", t3))); err != nil {
			t.Fatal(err)
		}
		wantResident(t, cc, "AC")
		wantEvicted(t, cc, "B")
	})
	t.Run("merge keeps position", func(t *testing.T) {
		cc := evictionCache(t, CarrierCacheOptions{MaxEntries: 2})
		report(t, cc, ek("A"), CacheUsable)
		report(t, cc, ek("B"), CacheUsable)
		if err := cc.Import(snapshotDoc(t, snapshotRow("A", evictionStart))); err != nil {
			t.Fatal(err)
		}
		report(t, cc, ek("C"), CacheUsable)
		wantEvicted(t, cc, "A")
	})
}

// E8.
func TestCacheBoundConfiguration(t *testing.T) {
	cc := evictionCache(t, CarrierCacheOptions{})
	if cc.config().maxEntries != DefaultCarrierCacheEntries || cc.config().maxImportBytes != DefaultCarrierCacheImportBytes ||
		cc.config().maxImportEntries != DefaultCarrierCacheImportEntries {
		t.Fatalf("defaults %+v", cc.config())
	}
	unlimited := evictionCache(t, CarrierCacheOptions{MaxEntries: -1})
	for i := range 5000 {
		report(t, unlimited, ek(strconv.Itoa(i)), CacheUsable)
	}
	if s := unlimited.Stats(); s.Entries != 5000 || s.Evictions != 0 {
		t.Fatalf("stats %+v", s)
	}
	single := evictionCache(t, CarrierCacheOptions{MaxEntries: 1})
	report(t, single, ek("A"), CacheUsable)
	report(t, single, ek("B"), CacheUsable)
	wantResident(t, single, "B")
	wantEvicted(t, single, "A")
}

const cacheEvictionAllocChild = "ZMUX_TEST_CACHE_EVICTION_ALLOC_CHILD"

// E9: per-operation allocations do not grow with the table.
func TestCacheEvictionAllocationsConstant(t *testing.T) {
	if os.Getenv(cacheEvictionAllocChild) != "1" {
		// AllocsPerRun counts allocations in the whole process. Run only
		// this test, with automatic GC and the flight recorder disabled.
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestCacheEvictionAllocationsConstant$", "-test.timeout=10s")
		cmd.Env = append(cmd.Environ(), cacheEvictionAllocChild+"=1", "GOGC=off", "GOMEMLIMIT=off")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("allocation test subprocess: %v\n%s", err, out)
		}
		return
	}

	const runs = 200
	allocs := func(size int) float64 {
		cc := evictionCache(t, CarrierCacheOptions{MaxEntries: size})
		// Reserve room for every distinct insertion, including the warm-up.
		// This keeps map growth and tombstones out of the eviction measurement.
		cc.m = make(map[CarrierCacheKey]*cacheEntry, size+runs+1)
		for i := range size {
			report(t, cc, ek(strconv.Itoa(i)), CacheUsable)
		}
		keys := make([]CarrierCacheKey, runs+1)
		for j := range keys {
			keys[j] = ek("new-" + strconv.Itoa(j))
		}
		i := 0
		n := testing.AllocsPerRun(runs, func() {
			if err := cc.update(keys[i], CacheUsable, CarrierObservation{}); err != nil {
				t.Fatal(err)
			}
			i++
		})
		if got := cc.Stats(); got != (CarrierCacheStats{Entries: size, Evictions: runs + 1}) {
			t.Fatalf("cache after insertions at size %d: %+v", size, got)
		}
		return n
	}
	if small, large := allocs(16), allocs(DefaultCarrierCacheEntries); small != large {
		t.Fatalf("allocations %v at 16 entries, %v at %d", small, large, DefaultCarrierCacheEntries)
	}
}

// E11: session close and binding replacement.
func TestCacheDemandWithdrawalUnpins(t *testing.T) {
	cc := evictionCache(t, CarrierCacheOptions{MaxEntries: 4})
	c := new(Conn)
	ctl := &SessionController{cache: cc}
	table := &candidateRegistry{recovery: map[CarrierCacheKey]Directions{ek("A"): Send, ek("B"): Receive}}
	sc := &SessionControl{c: c, ctl: ctl, recoveryNeed: Send | Receive, recoveryTable: table}
	cc.setRecoveryDemand(c, ek("A"), true)
	cc.setRecoveryDemand(c, ek("B"), true)
	if s := cc.Stats(); s.Pinned != 2 {
		t.Fatalf("stats %+v", s)
	}
	// A failed takeover withdraws nothing; a committed one keeps what the
	// next binding still needs.
	next := &SessionControl{c: c, ctl: ctl, recoveryNeed: Send, recoveryTable: table}
	sc.withdrawRecoveryLocked(next)
	if s := cc.Stats(); s.Pinned != 1 {
		t.Fatalf("after takeover %+v", s)
	}
	next.withdrawRecoveryLocked(nil) // session close
	if s := cc.Stats(); s.Pinned != 0 || s.Entries != 2 {
		t.Fatalf("after close %+v", s)
	}
}

// E12.
func TestCacheUnhealthyObservationCreatesNothing(t *testing.T) {
	cc := evictionCache(t, CarrierCacheOptions{})
	cc.observeHealthyMember(&memberFeedback{key: ek("A")}, evictionStart, false)
	if s := cc.Stats(); s.Entries != 0 {
		t.Fatalf("stats %+v", s)
	}
}

// E15.
func TestCacheImportResourceLimits(t *testing.T) {
	const maxBytes, maxRows = 1024, 3
	rows := func(n int) []byte {
		entries := make([]cacheSnapshotEntry, n)
		for i := range entries {
			entries[i] = snapshotRow(strconv.Itoa(i), evictionStart)
		}
		return snapshotDoc(t, entries...)
	}
	padded := func(size int) []byte {
		doc := snapshotDoc(t, snapshotRow("A", evictionStart))
		return append(doc, bytes.Repeat([]byte(" "), size-len(doc))...)
	}
	cc := evictionCache(t, CarrierCacheOptions{MaxEntries: -1, MaxImportBytes: maxBytes})
	if err := cc.Import(padded(maxBytes + 1)); !errors.Is(err, ErrCarrierCacheLimit) {
		t.Fatalf("bytes: %v", err)
	}
	if s := cc.Stats(); s.Entries != 0 {
		t.Fatalf("rejected import changed the cache: %+v", s)
	}
	if err := cc.Import(padded(maxBytes)); err != nil {
		t.Fatal(err)
	}
	rowsOnly := evictionCache(t, CarrierCacheOptions{MaxEntries: -1, MaxImportBytes: -1, MaxImportEntries: maxRows})
	if err := rowsOnly.Import(rows(maxRows + 1)); !errors.Is(err, ErrCarrierCacheLimit) {
		t.Fatalf("rows: %v", err)
	}
	if s := rowsOnly.Stats(); s.Entries != 0 {
		t.Fatalf("rejected import changed the cache: %+v", s)
	}
	if err := rowsOnly.Import(rows(maxRows)); err != nil {
		t.Fatal(err)
	}
	open := evictionCache(t, CarrierCacheOptions{MaxEntries: -1, MaxImportEntries: -1, MaxImportBytes: -1})
	if p := open.config(); p.maxImportEntries != 0 || p.maxImportBytes != 0 {
		t.Fatalf("disabled import limits resolved to %+v", p)
	}
	if err := open.Import(rows(maxRows + 1)); err != nil {
		t.Fatal(err)
	}
}
