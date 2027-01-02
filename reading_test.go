package zmux

import (
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func TestReading(t *testing.T) {
	at := time.Unix(100, 0)
	var none Reading[time.Duration]
	if _, ok := none.Get(); ok || none.String() != "-" || !none.At().IsZero() || !none.Until().IsZero() {
		t.Fatalf("zero reading %+v", none)
	}
	if _, ok := none.Last(); ok {
		t.Fatal("zero reading has a last value")
	}
	// Zero is a measurement like any other.
	r := Reading[time.Duration]{at: at, until: at.Add(time.Second), has: true, current: true}
	if d, ok := r.Get(); !ok || d != 0 || r.String() != "0ms" {
		t.Fatalf("measured zero: %v, %t, %q", d, ok, r)
	}
	old := Reading[uint64]{value: 7, at: at, until: at.Add(time.Second), has: true}
	if v, ok := old.Get(); ok || v != 0 || old.String() != "-" {
		t.Fatalf("expired: %d, %t, %q", v, ok, old)
	}
	if v, ok := old.Last(); !ok || v != 7 || !old.At().Equal(at) {
		t.Fatalf("last value %d, %t at %v", v, ok, old.At())
	}
	if _, ok := old.Reference(); ok {
		t.Fatal("a reading without a controller has a reference")
	}
}

// A reading made for a test follows the same rules as one of a snapshot.
func TestNewReading(t *testing.T) {
	at := time.Unix(100, 0)
	until := at.Add(time.Second)
	for _, tc := range []struct {
		now     time.Time
		current bool
	}{{at, true}, {until.Add(-1), true}, {until, false}} {
		r := NewReading(5*time.Millisecond, at, until, time.Second, tc.now)
		if v, ok := r.Get(); ok != tc.current || ok && v != 5*time.Millisecond {
			t.Errorf("at %v: %v, %v", tc.now, v, ok)
		}
		if v, ok := r.Last(); !ok || v != 5*time.Millisecond || !r.At().Equal(at) || !r.Until().Equal(until) || r.Interval() != time.Second {
			t.Errorf("at %v: %+v", tc.now, r)
		}
		if _, ok := r.Reference(); ok {
			t.Error("a made-up reading is evidence")
		}
	}
}

func TestReadingFormat(t *testing.T) {
	duration := func(d time.Duration) string {
		return Reading[time.Duration]{value: d, has: true, current: true}.String()
	}
	number := func(v uint64, unit readingUnit) string {
		return Reading[uint64]{value: v, unit: unit, has: true, current: true}.String()
	}
	loss := func(lost, sent uint64) string {
		return Reading[Loss]{value: Loss{Lost: lost, Sent: sent}, has: true, current: true}.String()
	}
	for _, tc := range [][2]string{
		{duration(38 * time.Millisecond), "38ms"}, {duration(1500 * time.Microsecond), "1.5ms"}, {duration(2 * time.Millisecond), "2ms"},
		{number(3, unitNone), "3"}, {number(999, unitBytes), "999B"}, {number(999_499, unitBytes), "999KB"},
		{number(999_500, unitBytes), "1.0MB"}, {number(9_640_000, unitRate), "9.6MB/s"}, {number(999_960_000, unitBytes), "1.0GB"},
		{number(1<<64-1, unitBytes), "18.4EB"},
		{loss(0, 100), "0%"}, {loss(1, 10_000), "<0.1%"}, {loss(12, 1000), "1.2%"}, {loss(1, 1), "100%"},
	} {
		if tc[0] != tc[1] {
			t.Errorf("%q, want %q", tc[0], tc[1])
		}
	}
}

func TestStatsFormat(t *testing.T) {
	rate := func(v uint64) Reading[uint64] {
		return Reading[uint64]{value: v, unit: unitRate, has: true, current: true}
	}
	ms := func(v int) Reading[time.Duration] {
		return Reading[time.Duration]{value: time.Duration(v) * time.Millisecond, has: true, current: true}
	}
	p := PipeStats{PipeID: 4, Carrier: CarrierQUIC, RTT: PipeRTT{Smoothed: ms(38), Base: ms(31)},
		Send:    PipeSend{State: OutboundActive, Capacity: rate(12_500_000), Throughput: rate(9_600_000)},
		Receive: PipeReceive{State: InboundOpen}}
	const want = "pipe 4 quic active rtt=38ms base=31ms cap=12.5MB/s tx=9.6MB/s rx=-"
	if got := p.String(); len(got) < len(want) || got[:len(want)] != want {
		t.Fatalf("%q", got)
	}
	s := SessionStats{Send: SessionSend{BytesUnsent: 2048, WindowRemaining: 1_000_000}, Pipes: SessionPipes{Active: 2}}
	if got := s.String(); got != "session unsent=2KB stream-blocked=0B session-blocked=0B limit-blocked=0B window-left=1.0MB unread=0B pipes=2" {
		t.Fatalf("%q", got)
	}
}

func TestReadingJSON(t *testing.T) {
	id := NewCarrierID()
	p := PipeStats{PipeID: 4, Label: "a", Failure: errors.New("broken"),
		RTT:  PipeRTT{Smoothed: Reading[time.Duration]{value: time.Millisecond, has: true, current: true}, Base: Reading[time.Duration]{value: 7, has: true}},
		Send: PipeSend{CarrierID: id, Loss: Reading[Loss]{value: Loss{Sent: 10, Lost: 1, CarrierID: id}, has: true, current: true}}}
	type pipe struct {
		PipeID  int
		Label   string
		Failure *string
		RTT     map[string]*int64
		Send    struct {
			CarrierID string
			Loss      *struct {
				Sent, Lost int
				CarrierID  string
			}
			Capacity *int
		}
	}
	decode := func(v any) (out pipe) {
		t.Helper()
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(b, &out); err != nil { //nolint:musttag // The keys are the field names.
			t.Fatalf("%v in %s", err, b)
		}
		return out
	}
	got := decode(p)
	if rtt := got.RTT["Smoothed"]; rtt == nil || *rtt != 1_000_000 || got.RTT["Base"] != nil || got.Send.Capacity != nil {
		t.Fatalf("readings: %+v", got)
	}
	if got.PipeID != 4 || got.Label != "a" || got.Failure == nil || *got.Failure != "broken" {
		t.Fatalf("fields: %+v", got)
	}
	if l := got.Send.Loss; l == nil || l.Sent != 10 || l.Lost != 1 || l.CarrierID != id.String() || got.Send.CarrierID != id.String() {
		t.Fatalf("connection %v: %+v", id, got.Send)
	}
	if got := decode(&PipeStats{}); got.Failure != nil || got.Send.CarrierID != "" {
		t.Fatalf("empty: %+v", got)
	}
	for _, v := range []any{SessionStats{}, StreamStats{}, PipeLanes{}, PipeDiagnostics{}, ConnSnapshot{Pipes: []PipeStats{{}}, Carriers: []CarrierSample{{}}}, SessionDiagnostics{}, PipeShapingStats{}, PipeHealth{}} {
		if _, err := json.Marshal(v); err != nil {
			t.Errorf("%T: %v", v, err)
		}
	}
}
