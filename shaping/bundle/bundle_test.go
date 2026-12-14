package bundle

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/shaping/machine"
)

// Synthetic fixtures written by hand from the format.
const (
	defA    = `[{"start":0,"states":[{"record":{"pad":32}}]}]`
	defB    = `[{"start":0,"states":[{"record":{"pad":{"t":[[1,0,64]]}}}]}]`
	session = `{"max_added_delay":5000,"accounts":{` +
		`"ongoing":{"scope":"direction","kind":"window","window_seconds":10,"extra_bytes_ppm":50000,"floor_bytes":0},` +
		`"handshake":{"scope":"direction","kind":"open"},` +
		`"cover":{"scope":"direction","kind":"balance","ceiling":2000,"initial":1000,"per_mb":100000}},` +
		`"charges":{"ongoing":[["ongoing"]],"handshake":[["handshake"]],"cover":[["cover"],["ongoing"]]},` +
		`"defaults":{"record":"ongoing","datagram":"ongoing","handshake":"handshake","cover":"cover"}}`
	// lean is a complete budget with a small delay bound and no cover.
	lean = `{"max_added_delay":2000,"accounts":{"ongoing":{"scope":"direction","kind":"window","window_seconds":10,"extra_bytes_ppm":50000,"floor_bytes":540}},` +
		`"charges":{"ongoing":[["ongoing"]]},"defaults":{"record":"ongoing"}}`
	pool = `{"count":2,"dial_after":[1000000,5000000],"dial_jitter":100000,` +
		`"retire":[{"metric":"age","above":600000000,"jitter":200000}],"probe_interval":15000000,"probe_jitter":250000}`
)

func bundleJSON(next string) string {
	n := "null"
	if next != "" {
		n = `"` + next + `"`
	}
	return fmt.Sprintf(`{"generated_at":"2026-01-01T00:00:00Z","next_change":%s,"session_budget":{"up":%s,"down":%s},"kinds":{`+
		`"websocket":[{"machines":%s,"pool":%s}],`+
		`"quic":[{"machines":%s}],`+
		`"split":[{}],`+
		`"default":[{"machines":%s}]}}`, n, session, lean, defA, pool, defB, defB)
}

func TestParseValid(t *testing.T) {
	b, err := Parse([]byte(bundleJSON("2026-01-02T00:00:00+01:00")), ParseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !b.GeneratedAt().Equal(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)) {
		t.Errorf("generated_at %v", b.GeneratedAt())
	}
	if !b.NextChange().Equal(time.Date(2026, 1, 1, 23, 0, 0, 0, time.UTC)) {
		t.Errorf("next_change %v", b.NextChange())
	}
	if got := strings.Join(b.Kinds(), ","); got != "default,websocket,split,quic" {
		t.Errorf("kinds %s", got)
	}
	ws := b.Entry(zmux.CarrierWebSocket)
	if ws == nil || !ws.Candidate.HasMachines() || !ws.Candidate.HasPool() {
		t.Fatalf("websocket entry %+v", ws)
	}
	up := b.DirectionBudget("up", machine.Options{})()
	if cover := up.Accounts["cover"]; cover.Kind != shaping.KindBalance || cover.Ceiling != 2000 || cover.Initial != 1000 || cover.PerMB != 100000 ||
		up.MaxAddedDelay != 5*time.Millisecond || up.Defaults[shaping.ClassCover] != "cover" || len(up.Charges["cover"]) != 2 || up.Validate() != nil {
		t.Errorf("up budget %+v", up)
	}
	if e := b.Entry(zmux.CarrierSplit); e == nil || e.Candidate.HasMachines() || e.Candidate.HasPool() {
		t.Errorf("split entry %+v: a listed empty kind does not fall back", e)
	}
	def, _ := b.Default()
	if b.Entry(zmux.CarrierHTTP3) != def || b.Entry(0) != def || def == nil {
		t.Error("default fallback")
	}
	down := b.DirectionBudget("down", machine.Options{})()
	if _, cover := down.Defaults[shaping.ClassCover]; cover || len(down.Accounts) != 1 || down.MaxAddedDelay != 2*time.Millisecond || down.Validate() != nil {
		t.Errorf("down budget %+v", down)
	}
	if _, ok := b.Lookup(zmux.CarrierHTTP3); ok {
		t.Error("Lookup falls back")
	}
	if !strings.Contains(string(b.Raw()), `"quic"`) {
		t.Error("raw")
	}
}

func TestDirectionGateBoundary(t *testing.T) {
	const kinds = `"kinds":{"default":[{}],"quic":[{"machines":[{"start":0,"states":[{"enter":[{"op":"rate","rate":%d,"burst":64}]}]}]}]}`
	for _, budget := range []string{"", `"session_budget":{"up":null},`, `"session_budget":{"up":` + session + `,"down":` + lean + `},`} {
		for _, rate := range []int{4_080_000, 4_079_999} {
			raw := fmt.Sprintf("{"+budget+kinds+"}", rate)
			b, err := Parse([]byte(raw), ParseOptions{})
			if rate == 4_079_999 { // 8160 B needs 2001 us after rounding up
				if fe, ok := errors.AsType[*machine.FormatError](err); !ok || fe.Class != "conflict" || b != nil {
					t.Fatalf("rate %d, %s: got %v, want conflict", rate, budget, err)
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			for _, dir := range []string{"up", "down"} {
				draw := b.DirectionBudget(dir, machine.Options{})
				if draw == nil {
					t.Fatalf("missing %s gate certificate", dir)
				}
				if got := draw(); got.RequiredGateWait != 2*time.Millisecond || got.MinGateRate != uint64(rate) {
					t.Errorf("%s: certificate %+v", dir, got)
				}
			}
		}
	}
	// A larger delay bound in both directions admits the same slow carrier.
	raw := fmt.Sprintf(`{"session_budget":{"up":%s,"down":%s},`+kinds+"}", session, session, 4_079_999)
	b, err := Parse([]byte(raw), ParseOptions{})
	if err != nil {
		t.Fatal(err)
	}
	gate := b.DirectionBudget("down", machine.Options{})()
	if gate.RequiredGateWait != 2001*time.Microsecond || gate.Fits(shaping.Limits{MaxAddedDelay: 2 * time.Millisecond}) {
		t.Fatalf("certificate passed to engine: %+v", gate)
	}
}

func TestKindNames(t *testing.T) {
	for _, n := range kindNames {
		k, ok := kindByName[n]
		if !ok || KindName(k) != n {
			t.Errorf("kind %s does not map to a zmux carrier kind", n)
		}
	}
	if KindName(0) != DefaultKind {
		t.Error("KindName(0)")
	}
}

func TestParseBounds(t *testing.T) {
	in := []byte(bundleJSON(""))
	if _, err := Parse(in, ParseOptions{MaxBytes: len(in) - 1}); err == nil {
		t.Error("MaxBytes not applied")
	}
	if _, err := Parse(in, ParseOptions{MaxBytes: -1}); err != nil {
		t.Error(err)
	}
	if _, err := Parse(in, ParseOptions{Size: machine.SizeLimits{MaxBytes: 10}}); err == nil {
		t.Error("candidate MaxBytes not applied")
	}
	big := `{"kinds":{"default":[{"pool":{"count":{"t":[[1,1,1],[1,2,2],[1,3,3]]}}}]}}`
	if _, err := Parse([]byte(big), ParseOptions{Size: machine.SizeLimits{MaxSegments: 2}}); err == nil {
		t.Error("MaxSegments not applied")
	}
}

func FuzzParse(f *testing.F) {
	f.Add([]byte(bundleJSON("2026-01-02T00:00:00Z")))
	f.Add([]byte(`{"generated_at":"2026-01-01T00:00:00Z","kinds":{"default":[{}]}}`))
	f.Add([]byte(`{"kinds":{"quic":null,"default":[{"budget":null}]}}`))
	f.Fuzz(func(t *testing.T, in []byte) {
		b, err := Parse(in, ParseOptions{})
		if err != nil {
			return
		}
		// A valid bundle parses again from its own bytes.
		if _, err := Parse(b.Raw(), ParseOptions{}); err != nil {
			t.Fatal(err)
		}
	})
}
