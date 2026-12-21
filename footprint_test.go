package zmux

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"
)

// Performance gate (opt-in): the live heap of idle sessions,
// streams and multipath sessions, both ends in this process over
// loopback TCP, after a warm-up, without idle timeout or keep-alive,
// once the idle pipes gave their buffers back. Run alone (the race
// detector and parallel tests distort it). See testdata/footprint/README.md for
// calibration and the immutable regression anchor.
//
//	ZMUX_FOOTPRINT=1 go test -run '^TestFootprint$' -count=1 -v .

const (
	fpN       = 200
	fpStreams = 10000
	fpTCP     = "idle session pair, loopback TCP"
	fpStream  = "idle stream (both ends)"
	fpMP      = "idle multipath session pair, two TCP pipes"
)

// Section 9.2 bounds the live heap of both ends together, independently
// of any allowance used by the regression gate.
var footprintLimits = footprintTotals{
	fpTCP:    17408 * fpN,
	fpStream: 1536 * fpStreams,
	fpMP:     49152 * fpN,
}

// warmGoroutines leaves n goroutine descriptors in the runtime's free
// list: the runtime never frees them, so a phase that runs more goroutines
// at once than any before it (timer callbacks, which a quiet session does
// not have once settled) would otherwise count their descriptors.
func warmGoroutines(n int) {
	var wg sync.WaitGroup
	start := make(chan struct{})
	for range n {
		wg.Go(func() { <-start })
	}
	close(start)
	wg.Wait()
}

func heapNow() uint64 {
	var m runtime.MemStats
	for range 3 {
		runtime.GC()
	}
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

func fpConfig() *Config {
	return &Config{Timeouts: Timeouts{MaxIdleTimeout: -1}, Scheduling: Scheduling{Liveness: Liveness{KeepAlivePeriod: -1}}}
}

func fpMPConfig() *Config {
	return &Config{Timeouts: Timeouts{MaxIdleTimeout: -1}, Scheduling: Scheduling{Liveness: Liveness{KeepAlivePeriod: -1}}, Multipath: MultipathConfig{SteadyAttachments: 4, PipeAuth: PipeAuth{PSK: []byte("a pre-shared key of 32 bytes...."), EndToEnd: true}}}
}

func fpPairs(t *testing.T, n int) [][2]*Conn {
	t.Helper()
	return fpPairsOver(t, n, nil)
}

func fpPairsOver(t *testing.T, n int, ln net.Listener) [][2]*Conn {
	t.Helper()
	ctx := context.Background()
	out := make([][2]*Conn, n)
	for i := range out {
		a, b := fpCarrier(t, ln)
		ch := make(chan *Conn, 1)
		go func() {
			s, err := Start(ctx, NetPipe(b), RoleServer, fpConfig())
			if err != nil {
				t.Error(err)
			}
			ch <- s
		}()
		c, err := Start(ctx, NetPipe(a), RoleClient, fpConfig())
		if err != nil {
			t.Fatal(err)
		}
		out[i] = [2]*Conn{c, <-ch}
	}
	return out
}

func fpCarrier(t *testing.T, ln net.Listener) (net.Conn, net.Conn) {
	t.Helper()
	if ln == nil {
		return net.Pipe()
	}
	a, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	b, err := ln.Accept()
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	return a, b
}

func fpMPPairs(t *testing.T, l *Listener, ln net.Listener, n int) [][2]*Conn {
	t.Helper()
	ctx := context.Background()
	out := make([][2]*Conn, n)
	for i := range out {
		a, b := fpCarrier(t, ln)
		go func() { _ = l.HandlePipe(ctx, NetPipe(b), PipeHint{}) }()
		c, err := Start(ctx, NetPipe(a), RoleClient, fpMPConfig())
		if err != nil {
			t.Fatal(err)
		}
		s, err := l.Accept(ctx)
		if err != nil {
			t.Fatal(err)
		}
		a2, b2 := fpCarrier(t, ln)
		go func() { _ = l.HandlePipe(ctx, NetPipe(b2), PipeHint{}) }()
		if _, err := c.AddPipe(ctx, NetPipe(a2), PipeOptions{SendStandby: Set(true), ReceiveStandby: Set(true)}); err != nil {
			t.Fatal(err)
		}
		out[i] = [2]*Conn{c, s}
	}
	return out
}

func closePairs(v [][2]*Conn) {
	for _, p := range v {
		_ = p[0].Close()
		_ = p[1].Close()
	}
	for _, p := range v {
		_ = p[0].Wait()
		_ = p[1].Wait()
	}
}

func fpHeapProfile(t *testing.T, suffix string) {
	t.Helper()
	name := os.Getenv("ZMUX_FOOTPRINT_PROFILE")
	if name == "" {
		return
	}
	w, err := os.Create(name + suffix)
	if err != nil {
		t.Fatal(err)
	}
	err = pprof.WriteHeapProfile(w)
	if closeErr := w.Close(); closeErr != nil {
		t.Fatal(closeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
}

func fpStreamBatch(t *testing.T, idle time.Duration, measure bool) (before, after uint64) {
	t.Helper()
	cfg := fpConfig()
	cfg.MaxIncomingStreams = 2 * fpStreams
	a, b := net.Pipe()
	c, s := startTestPair(t, a, b, cfg, cfg)
	defer closePairs([][2]*Conn{{c, s}})
	if measure {
		time.Sleep(idle)
		before = heapNow()
	}
	ctx := context.Background()
	streams := make([][2]*Stream, fpStreams)
	var buf [1]byte
	for i := range streams {
		x, err := c.OpenBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = x.Write(buf[:]); err != nil {
			t.Fatal(err)
		}
		y, err := s.AcceptBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = io.ReadFull(y, buf[:]); err != nil {
			t.Fatal(err)
		}
		streams[i] = [2]*Stream{x, y}
	}
	if measure {
		time.Sleep(idle)
		after = heapNow()
		fpHeapProfile(t, ".streams")
	}
	runtime.KeepAlive(streams)
	return before, after
}

func TestFootprint(t *testing.T) {
	if os.Getenv("ZMUX_FOOTPRINT") == "" {
		t.Skip("ZMUX_FOOTPRINT not set")
	}
	anchor := os.Getenv("ZMUX_FOOTPRINT_ANCHOR")
	if anchor == "" && (os.Getenv("ZMUX_FOOTPRINT_RECORD") != "" || os.Getenv("ZMUX_FOOTPRINT_CALIBRATION") != "") {
		t.Fatal("recording needs an anchor path")
	}
	measurements := footprintTotals{}
	idle := 1500 * time.Millisecond
	if d, err := time.ParseDuration(os.Getenv("ZMUX_FOOTPRINT_IDLE")); err == nil {
		idle = d
	}
	check := func(name string, before, after uint64, n int) {
		if after <= before {
			t.Fatalf("%s: invalid heap samples %d to %d", name, before, after)
		}
		total := after - before
		measurements[name] = total
		t.Logf("%s: %d B / %d = %.4f B", name, total, n, float64(total)/float64(n))
		if limit := footprintLimits[name]; total > limit {
			t.Errorf("%s: %d B exceeds absolute bound %d B", name, total, limit)
		}
	}
	if os.Getenv("ZMUX_FOOTPRINT_PRECISE") != "" {
		runtime.MemProfileRate = 4096
	}
	// Sessions: a warm-up round (with a stream each), then the measured
	// one.
	warmup := fpPairs(t, fpN)
	for _, p := range warmup {
		st, _ := p[0].OpenBi(context.Background())
		_, _ = st.Write([]byte{1})
		ss, _ := p[1].AcceptBi(context.Background())
		_, _ = io.ReadFull(ss, make([]byte, 1))
	}
	closePairs(warmup)
	warmGoroutines(20 * fpN)
	time.Sleep(idle) // the closed sessions' memory released
	g0 := runtime.NumGoroutine()
	before := heapNow()
	fpHeapProfile(t, ".before")
	v := fpPairs(t, fpN)
	time.Sleep(idle)
	after := heapNow()
	fpHeapProfile(t, "")
	// Include the complete public endpoints, drivers and in-memory carrier.
	// net.Pipe has its own channels and parked select state. Report this
	// extra carrier separately. Both release gates use actual TCP sockets.
	t.Logf("idle session pair, in-memory pipe: %.0f B", (float64(after)-float64(before))/fpN)
	if g := float64(runtime.NumGoroutine()-g0) / (2 * fpN); g > 2 {
		t.Errorf("goroutines per idle session (one end): %.2f, more than 2", g)
	}

	closePairs(v)

	// The same over loopback TCP (the sockets' user-space state counted).
	tl, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tl.Close() }()
	closePairs(fpPairsOver(t, fpN, tl))
	time.Sleep(idle)
	g0 = runtime.NumGoroutine()
	before = heapNow()
	fpHeapProfile(t, ".beforetcp")
	v = fpPairsOver(t, fpN, tl)
	time.Sleep(idle)
	after = heapNow()
	fpHeapProfile(t, ".tcp")
	check(fpTCP, before, after, fpN)
	if g := float64(runtime.NumGoroutine()-g0) / (2 * fpN); g > 2 {
		t.Errorf("goroutines per idle TCP session (one end): %.2f, more than 2", g)
	}
	closePairs(v)

	// Release a full warm-up population, including its session tables.
	// The measured pair stays live across both cuts.
	fpStreamBatch(t, idle, false)
	start, end := fpStreamBatch(t, idle, true)
	check(fpStream, start, end, fpStreams)

	// Multipath: two pipe pairs, the second standby, after the join.
	warm := mustNewListener(&ListenerConfig{Config: fpMPConfig()})
	closePairs(fpMPPairs(t, warm, tl, fpN))
	_ = warm.Close()
	l := mustNewListener(&ListenerConfig{Config: fpMPConfig()})
	defer func() { _ = l.Close() }()
	time.Sleep(idle)
	g0 = runtime.NumGoroutine()
	before = heapNow()
	fpHeapProfile(t, ".beforemp")
	mv := fpMPPairs(t, l, tl, fpN)
	// Quiet-session probing ends 15 s after the join.
	time.Sleep(16 * time.Second)
	after = heapNow()
	fpHeapProfile(t, ".mp")
	check(fpMP, before, after, fpN)
	if g := float64(runtime.NumGoroutine()-g0) / (2 * fpN); g > 4 {
		t.Errorf("goroutines per idle multipath session (one end): %.2f, more than 4", g)
	}
	closePairs(mv)
	if anchor != "" && !t.Failed() {
		config := footprintConfig{
			Platform: runtime.GOOS + "/" + runtime.GOARCH + " " + runtime.Version(),
			ABI:      footprintABI(), Parallelism: runtime.GOMAXPROCS(0),
			Idle: idle, Precise: os.Getenv("ZMUX_FOOTPRINT_PRECISE") != "",
			Pairs: fpN, Streams: fpStreams, Method: "heapalloc-3gc-tcp-pipe-standby-v2",
		}
		checkFootprintRegression(t, anchor, footprintAnchor{footprintConfig: config, Bytes: measurements})
	}
}

type footprintConfig struct {
	Platform    string        `json:"platform"`
	ABI         string        `json:"abi"`
	Parallelism int           `json:"parallelism"`
	Idle        time.Duration `json:"idle"`
	Precise     bool          `json:"precise"`
	Pairs       int           `json:"pairs"`
	Streams     int           `json:"streams"`
	Method      string        `json:"method"`
}

func footprintABI() string {
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, s := range info.Settings {
			if s.Key == "GO"+strings.ToUpper(runtime.GOARCH) {
				return s.Value
			}
		}
	}
	return ""
}

type footprintTotals map[string]uint64

type footprintAnchor struct {
	footprintConfig
	Bytes       footprintTotals   `json:"bytes"`
	Variation   footprintTotals   `json:"variation,omitempty"`
	Calibration []footprintTotals `json:"calibration,omitempty"`
	Reference   string            `json:"reference,omitempty"`
}

// The anchor is a separate run. Neither it nor any subsequent measurement
// contributes to the range of the independent reference runs.
func (a footprintAnchor) spread(name string) (uint64, error) {
	if len(a.Calibration) == 0 && len(a.Variation) == 0 {
		return 0, nil
	}
	if len(a.Calibration) < 2 || a.Reference == "" || len(a.Variation) != len(footprintLimits) {
		return 0, errors.New("incomplete footprint calibration")
	}
	var low, high uint64
	for _, run := range a.Calibration {
		n := run[name]
		if len(run) != len(footprintLimits) || n == 0 || n > footprintLimits[name] {
			return 0, fmt.Errorf("invalid calibration sample for %s", name)
		}
		if low == 0 || n < low {
			low = n
		}
		high = max(high, n)
	}
	if v, ok := a.Variation[name]; !ok || v != high-low {
		return 0, fmt.Errorf("incorrect calibrated range for %s", name)
	}
	return high - low, nil
}

func (a footprintAnchor) compare(sample footprintAnchor) error {
	if a.footprintConfig != sample.footprintConfig || len(a.Bytes) != len(footprintLimits) {
		return errors.New("footprint anchor was measured under different conditions")
	}
	for name, limit := range footprintLimits {
		before, total := a.Bytes[name], sample.Bytes[name]
		if before == 0 || before > limit || total == 0 || total > limit {
			return fmt.Errorf("%s: invalid batch (anchor %d, sample %d, absolute bound %d B)", name, before, total, limit)
		}
		spread, err := a.spread(name)
		if err != nil {
			return err
		}
		if total > before+spread {
			return fmt.Errorf("%s: %d B exceeds anchor %d B plus %d B calibrated variation", name, total, before, spread)
		}
	}
	return nil
}

func checkFootprintRegression(t *testing.T, path string, sample footprintAnchor) {
	t.Helper()
	if os.Getenv("ZMUX_FOOTPRINT_RECORD") != "" {
		if path := os.Getenv("ZMUX_FOOTPRINT_CALIBRATION"); path != "" {
			data, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			var ref footprintAnchor
			if err := json.Unmarshal(data, &ref); err != nil {
				t.Fatal(err)
			}
			if ref.footprintConfig != sample.footprintConfig || len(ref.Bytes) != 0 || len(ref.Calibration) == 0 {
				t.Fatal("expected an independent calibration for the same configuration")
			}
			sample.Reference, sample.Calibration, sample.Variation = ref.Reference, ref.Calibration, ref.Variation
		}
		if err := sample.compare(sample); err != nil {
			t.Fatal(err)
		}
		created, err := installFootprintAnchor(path, sample)
		if err != nil {
			t.Fatal(err)
		}
		if !created {
			t.Fatal("footprint anchor already exists")
		}
		return
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var baseline footprintAnchor
	if err := json.Unmarshal(data, &baseline); err != nil {
		t.Fatal(err)
	}
	if err := baseline.compare(sample); err != nil {
		t.Fatal(err)
	}
}

// Link the complete sample into place. An existing anchor wins even when
// two measurements finish at the same time.
func installFootprintAnchor(path string, sample footprintAnchor) (bool, error) {
	f, err := os.CreateTemp(filepath.Dir(path), ".footprint-anchor-*")
	if err != nil {
		return false, err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	writeErr := json.NewEncoder(f).Encode(sample)
	if err := errors.Join(writeErr, f.Close()); err != nil {
		return false, err
	}
	err = os.Link(f.Name(), path)
	if errors.Is(err, os.ErrExist) {
		return false, nil
	}
	return err == nil, err
}

func TestFootprintAnchorKeepsFirstSample(t *testing.T) {
	path := filepath.Join(t.TempDir(), "anchor.json")
	first := footprintAnchor{Bytes: footprintTotals{"metric": 100}}
	second := footprintAnchor{Bytes: footprintTotals{"metric": 110}}
	if installed, err := installFootprintAnchor(path, first); err != nil || !installed {
		t.Fatalf("first sample installed=%t, error=%v", installed, err)
	}
	if installed, err := installFootprintAnchor(path, second); err != nil || installed {
		t.Fatalf("second sample installed=%t, error=%v", installed, err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var got footprintAnchor
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got.Bytes["metric"] != first.Bytes["metric"] {
		t.Fatalf("anchor changed to %v", got.Bytes)
	}
}

// TestQuietSessionsFireNoTimer checks that settled quiet
// sessions (no idle timeout, no keep-alive) arm no timer, and settling
// takes a few timer callbacks, not a busy loop.
func TestQuietSessionsFireNoTimer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		before := timerFires.Load()
		a, b := net.Pipe()
		cfg := fpConfig()
		cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		pair(t, a, b, cfg, cfg)
		time.Sleep(time.Second + writerIdle)
		synctest.Wait()
		after := timerFires.Load()
		if n := after - before; n > 20 {
			t.Fatalf("%d timer callbacks while the session pair settled", n)
		}
		time.Sleep(2 * time.Second)
		synctest.Wait()
		if d := timerFires.Load() - after; d != 0 {
			t.Fatalf("%d timer callbacks in quiet sessions", d)
		}
	})
}

func TestStreamHeap(t *testing.T) {
	if os.Getenv("ZMUX_FOOTPRINT") == "" {
		t.Skip("ZMUX_FOOTPRINT not set")
	}
	synctest.Test(t, func(t *testing.T) {
		const n = 10000
		cfg := fpConfig()
		cfg.Runtime.ClockDomain = NewClockDomain(timeshim.Real)
		cfg.MaxIncomingStreams = 2 * n
		a, b := net.Pipe()
		c, s := pair(t, a, b, cfg, cfg)
		ctx := context.Background()
		settle := func() int64 { synctest.Wait(); time.Sleep(2 * time.Second); synctest.Wait(); return int64(heapNow()) }
		before := settle()
		v := make([][2]*Stream, n)
		var buf [1]byte
		for i := range v {
			x, e := c.OpenBi(ctx)
			if e != nil {
				t.Fatal(e)
			}
			if _, e = x.Write(buf[:]); e != nil {
				t.Fatal(e)
			}
			y, e := s.AcceptBi(ctx)
			if e != nil {
				t.Fatal(e)
			}
			if _, e = y.Read(buf[:]); e != nil {
				t.Fatal(e)
			}
			v[i] = [2]*Stream{x, y}
		}
		opened := settle()
		due := time.Now().Add(time.Hour)
		for _, p := range v {
			if err := p[0].SetDeadline(due); err != nil {
				t.Fatal(err)
			}
		}
		deadlines := settle()
		for _, p := range v {
			for _, x := range p {
				if e := x.Close(); e != nil {
					t.Fatal(e)
				}
			}
			for _, x := range p {
				if _, e := x.Read(buf[:]); !errors.Is(e, io.EOF) {
					t.Fatal(e)
				}
			}
		}
		clear(v)
		closed := settle()
		t.Logf("idle %d B/pair, deadlines %d B/stream (one end, both directions), after close %+d B", (opened-before)/n, (deadlines-opened)/n, closed-before)
		runtime.KeepAlive(c)
		runtime.KeepAlive(s)
	})
}

func TestDriverSettingsShared(t *testing.T) {
	cfg := fpMPConfig()
	cfg.Security.EarlyData.Remembered = []byte{1}
	if compileDriverConfig(cfg, cfg.handshakeTimeout(), cfg.joinTimeout()) != &defaultDriverConfig {
		t.Fatal("admission-only fields defeated sharing")
	}
	cfg.Timeouts.JoinTimeout = time.Second
	d := compileDriverConfig(cfg, cfg.handshakeTimeout(), cfg.joinTimeout())
	cfg.Timeouts.JoinTimeout = 2 * time.Second
	if d == nil || d == &defaultDriverConfig || d.joinTimeout() != time.Second || d.handshakeTimeout() != cfg.handshakeTimeout() {
		t.Fatal("driver settings changed after admission")
	}
}

func TestFootprintBatchGates(t *testing.T) {
	anchor := footprintAnchor{
		Reference: "reference",
		Bytes:     footprintTotals{fpTCP: 100, fpStream: 100, fpMP: 100},
		Calibration: []footprintTotals{
			{fpTCP: 90, fpStream: 95, fpMP: 100},
			{fpTCP: 100, fpStream: 100, fpMP: 100},
		},
		Variation: footprintTotals{fpTCP: 10, fpStream: 5, fpMP: 0},
	}
	sample := footprintAnchor{Bytes: footprintTotals{fpTCP: 110, fpStream: 105, fpMP: 100}}
	if err := anchor.compare(sample); err != nil {
		t.Fatal(err)
	}
	other := sample
	other.Method = "different warm-up"
	if anchor.compare(other) == nil {
		t.Fatal("reused a calibration with a different warm-up")
	}
	other = sample
	other.Streams++
	if anchor.compare(other) == nil {
		t.Fatal("reused a calibration for a different stream population")
	}
	sample.Bytes[fpTCP]++
	if anchor.compare(sample) == nil {
		t.Fatal("one byte over the calibrated batch passed")
	}
	anchor.Bytes[fpTCP] = footprintLimits[fpTCP]
	sample.Bytes[fpTCP] = footprintLimits[fpTCP] + 1
	if anchor.compare(sample) == nil {
		t.Fatal("variation increased the absolute bound")
	}
	sample.Bytes[fpTCP]--
	anchor.Variation[fpTCP]++
	if anchor.compare(sample) == nil {
		t.Fatal("accepted a spread inconsistent with calibration")
	}
	anchor.Variation, anchor.Calibration = nil, nil
	if anchor.compare(sample) == nil {
		t.Fatal("uncalibrated growth passed")
	}
}
