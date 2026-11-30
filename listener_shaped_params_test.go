package zmux

import (
	"context"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go/internal/core"
	"github.com/zmuxio/zmux-go/internal/leakcheck"
	"github.com/zmuxio/zmux-go/shaping"
	"github.com/zmuxio/zmux-go/varint"
)

// shapedParams is the record of the parameters record a shaped
// listener writes first on a new carrier, before reading anything of it:
// its sessions pad every record to padTo, with floor as the padding
// budget, on a session clock that never moves.
func shapedParams(t *testing.T, padTo int, floor uint64) (wireLen, padding int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := mpConfig()
	cfg.ClockDomain = NewClockDomain(timeshim.NewFake(time.Unix(1, 0)))
	cfg.ShapingLimits.Profile = &shaping.ProfileLimits{WindowSeconds: 10, ExtraBytesPPM: 50000, FloorBytes: floor, MaxAddedDelay: time.Second}
	k := &kindRecorder{padTo: padTo}
	cfg.Shaping = &ShapingPolicy{Factory: k.factory, Budget: func() shaping.Budget { return shaping.Budget{Profile: cfg.ShapingLimits.Profile} }}
	l := mustNewListener(&ListenerConfig{Config: cfg})
	defer func() { _ = l.Close() }()
	a, b := tcpPair(t)
	defer func() { _ = a.Close() }()
	go func() { _ = l.HandlePipe(ctx, NetPipe(b), PipeHint{}) }()
	_ = a.SetReadDeadline(time.Now().Add(5 * time.Second))
	rec := readParamsRecord(t, a)
	// Size, then the QX_TRANSPORT_PARAMETERS frame (type, length, block);
	// the rest of the record is padding.
	_, n := varint.ConsumeVarint(rec)
	_, m := varint.ConsumeVarint(rec[n:])
	size, q := varint.ConsumeVarint(rec[n+m:])
	return len(rec), len(rec) - (n + m + q + int(size))
}

// A shaped listener's early parameters are its session's own first
// record, shaped by its plan: with room in the padding budget, a pad_to
// of 300 makes the whole record, Size field included, 300 bytes (raw TCP:
// no carrier overhead or tag).
func TestShapedListenerParamsPadTo(t *testing.T) {
	if n, _ := shapedParams(t, 300, 1<<20); n != 300 {
		t.Fatalf("shaped parameters record %d bytes, want 300", n)
	}
}

// The padding budget caps the first record (the profile floor is all its
// padding may take, with no baseline before it): pad_to 300 under a floor
// of 40 bytes gives the unpadded record (its length varies with the GREASE
// parameter) with exactly 40 bytes of padding.
func TestShapedListenerParamsPadCapped(t *testing.T) {
	for _, floor := range []uint64{1, 40, 100} {
		n, pad := shapedParams(t, 300, floor)
		if pad != int(floor) || n >= 300 {
			t.Fatalf("floor %d: record %d bytes with %d padding, want the floor's %d", floor, n, pad, floor)
		}
	}
}

// readRecorder records what a carrier read.
type readRecorder struct {
	net.Conn
	mu  sync.Mutex
	got []byte
}

func (r *readRecorder) Read(p []byte) (int, error) {
	n, err := r.Conn.Read(p)
	r.mu.Lock()
	r.got = append(r.got, p[:n]...)
	r.mu.Unlock()
	return n, err
}

func (r *readRecorder) read() []byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.got)
}

// A Join on a shaped listener has the session the carrier would have
// started send its shaped parameters record first, then the Reply; the
// session dropped for the join leaves nothing of the listener's budget.
func TestShapedListenerJoinGetsParamsThenReply(t *testing.T) {
	leakcheck.Check(t)
	cfg := mpConfig()
	cfg.ShapingLimits.Profile = &shaping.ProfileLimits{WindowSeconds: 10, ExtraBytesPPM: 50000, FloorBytes: 1 << 20, MaxAddedDelay: time.Second}
	var shapers atomic.Int32
	cfg.Shaping = &ShapingPolicy{
		Factory: func(ShapedPipe) shaping.Shaper {
			shapers.Add(1)
			return &fnShaper{caps: shaping.CapPlan, plan: func(v *shaping.RecordView, rp *shaping.RecordPlan) {
				if v.Seq == 0 {
					rp.PadTo = 300
				}
			}}
		},
		Budget: func() shaping.Budget { return shaping.Budget{Profile: cfg.ShapingLimits.Profile} },
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	l := mustNewListener(&ListenerConfig{Config: cfg})
	defer func() { _ = l.Close() }()
	handle := func() (net.Conn, <-chan error) {
		a, b := net.Pipe()
		done := make(chan error, 1)
		go func() { done <- l.HandlePipe(ctx, NetPipe(b), PipeHint{}) }()
		return a, done
	}
	a, bootstrapDone := handle()
	client, err := Client(ctx, a, mpConfig())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(); waitDone(t, client) })
	server, err := l.Accept(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = server.Close(); waitDone(t, server) })
	b, joinDone := handle()
	join := &readRecorder{Conn: b}
	if _, err := client.AddPipe(ctx, NetPipe(join), PipeOptions{}); err != nil {
		t.Fatal(err)
	}
	got := join.read()
	cl, n := core.Classify(got, MaxRecordSize)
	if cl != core.ClassSession || n != 300 {
		t.Fatalf("the join carrier starts with %v of %d bytes, want the 300-byte parameters record", cl, n)
	}
	if len(got) == n {
		t.Fatal("no Reply after the parameters")
	}
	if got := shapers.Load(); got < 2 {
		t.Fatalf("%d shapers made, want the session's and the join carrier's", got)
	}
	// HandlePipe releases its classification reservation on return. The
	// sessions or the peer can finish independently of these handlers.
	for _, done := range []<-chan error{bootstrapDone, joinDone} {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("listener setup: %v", err)
			}
		case <-ctx.Done():
			t.Fatalf("waiting for listener setup: %v", ctx.Err())
		}
	}
	_ = client.Close()
	_ = server.Close()
	waitDone(t, client)
	waitDone(t, server)
	if after := l.budget.Used(); after != 0 {
		t.Fatalf("listener budget %d after setup and sessions ended, want 0", after)
	}
}
