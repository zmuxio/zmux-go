package helpers

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/leakcheck"
	"github.com/zmuxio/zmux-go/internal/wire"
	"github.com/zmuxio/zmux-go/varint"
)

// progressLog records every notification per direction.
// It also fails a call that overlaps another of its direction (delivery
// in issue order, each call returned before the next).
type progressLog struct {
	got     [2][]SpliceProgress
	mu      sync.Mutex
	active  [2]atomic.Int32
	overlap atomic.Bool
}

func (l *progressLog) observe(p SpliceProgress) {
	if l.active[p.Direction].Add(1) != 1 {
		l.overlap.Store(true)
	}
	defer l.active[p.Direction].Add(-1)
	l.mu.Lock()
	defer l.mu.Unlock()
	l.got[p.Direction] = append(l.got[p.Direction], p)
}

// check: monotonic, one Final, last, equal to the result.
func (l *progressLog) check(t *testing.T, res SpliceResult) {
	t.Helper()
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.overlap.Load() {
		t.Fatal("observer calls of one direction overlapped")
	}
	for i, d := range [...]SpliceDirection{res.AtoB, res.BtoA} {
		seq := l.got[i]
		if len(seq) == 0 || !seq[len(seq)-1].Final {
			t.Fatalf("direction %d: %+v", i, seq)
		}
		for k, p := range seq {
			if p.Final != (k == len(seq)-1) || k > 0 && (p.Bytes < seq[k-1].Bytes || p.DatagramBytes < seq[k-1].DatagramBytes) {
				t.Fatalf("direction %d: %+v", i, seq)
			}
		}
		if f := seq[len(seq)-1]; f.Bytes != d.Bytes || f.DatagramBytes != d.DatagramBytes {
			t.Fatalf("direction %d: final %+v, result %d/%d", i, f, d.Bytes, d.DatagramBytes)
		}
	}
}

func progressRelay(t *testing.T, cfg *zmux.Config, fwd func(context.Context, *zmux.Stream, *zmux.Stream) (SpliceResult, error)) (cs, ss *zmux.Stream, done <-chan SpliceResult) {
	t.Helper()
	cfg = cfg.Clone()
	cfg.Runtime.ClockDomain = zmux.NewClockDomain(timeshim.Real)
	a1, b1 := net.Pipe()
	client, rin := pair(t, a1, b1, cfg, cfg)
	a2, b2 := net.Pipe()
	rout, server := pair(t, a2, b2, cfg, cfg)
	return relayStreams(t, t.Context(), client, rin, rout, server, fwd)
}

// endBtoA closes the server side and drains the client.
func endBtoA(t *testing.T, cs, ss *zmux.Stream) {
	t.Helper()
	_ = ss.Close()
	if _, err := io.ReadAll(cs); err != nil {
		t.Fatal(err)
	}
}

// P-CHUNK, P-ZERO-IMPACT: reliable progress per accepted chunk on the
// static path, which the observer alone does not leave.
func TestSpliceProgressChunks(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		var log progressLog
		cs, ss, done := progressRelay(t, nil, func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
			return Splice(ctx, a, b, &SpliceOptions{Chunk: 4, OnProgress: log.observe})
		})
		if _, err := cs.Write([]byte("abcdefghijk")); err != nil {
			t.Fatal(err)
		}
		_ = cs.Close()
		if got, err := io.ReadAll(ss); err != nil || string(got) != "abcdefghijk" {
			t.Fatalf("%q, %v", got, err)
		}
		endBtoA(t, cs, ss)
		res := <-done
		log.check(t, res)
		var seq []uint64
		for _, p := range log.got[0] {
			seq = append(seq, p.Bytes)
		}
		if want := []uint64{4, 8, 11, 11}; !slicesEqual(seq, want) || res.AtoB.Handoffs != nil {
			t.Fatalf("progress %v, handoffs %v", seq, res.AtoB.Handoffs)
		}
		if b := log.got[1]; len(b) != 1 || b[0].Bytes != 0 {
			t.Fatalf("BtoA %+v", b)
		}
	})
}

func slicesEqual(a, b []uint64) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// P-PANIC: a panicking observer is detached from its direction only.
func TestSpliceProgressPanicDetaches(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		var log progressLog
		calls := 0
		cs, ss, done := progressRelay(t, nil, func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
			return Splice(ctx, a, b, &SpliceOptions{OnProgress: func(p SpliceProgress) {
				if p.Direction == SpliceAtoB {
					calls++
					panic("observer")
				}
				log.observe(p)
			}})
		})
		for range 3 {
			if _, err := cs.Write([]byte("xy")); err != nil {
				t.Fatal(err)
			}
			buf := make([]byte, 2)
			if _, err := io.ReadFull(ss, buf); err != nil {
				t.Fatal(err)
			}
		}
		_ = cs.Close()
		if _, err := io.ReadAll(ss); err != nil {
			t.Fatal(err)
		}
		endBtoA(t, cs, ss)
		res := <-done
		if calls != 1 || res.AtoB.Bytes != 6 || res.AtoB.End.Kind != SpliceFinished || len(log.got[1]) != 1 {
			t.Fatalf("calls %d, result %+v, BtoA %+v", calls, res.AtoB, log.got[1])
		}
	})
}

// P-RETURN, P-BLOCK-CROSS: Splice returns only after the observer has
// returned, and a blocked direction does not hold up the other.
func TestSpliceProgressReturnWaitsForObserver(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var log progressLog
		cs, ss, done := progressRelay(t, nil, func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
			return Splice(ctx, a, b, &SpliceOptions{OnProgress: func(p SpliceProgress) {
				log.observe(p)
				if p.Direction == SpliceAtoB && !p.Final {
					<-release
				}
			}})
		})
		if _, err := cs.Write([]byte("a")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // AtoB blocks in its observer
		if _, err := ss.Write([]byte("b")); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 1)
		if _, err := io.ReadFull(cs, buf); err != nil {
			t.Fatal(err)
		}
		_ = ss.Close()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("Splice returned while an observer was running")
		default:
		}
		close(release)
		_ = cs.Close()
		if _, err := io.ReadAll(ss); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadAll(cs); err != nil {
			t.Fatal(err)
		}
		log.check(t, <-done)
	})
}

// P-ORDER, P-FINAL-ONCE, P-CANCEL-ACCEPTED: on the controlled relay a
// reset direction issues its Final before DirectionFinished, once, with
// the result's values.
func TestSpliceProgressRelayFinalBeforeFinished(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var order []string
		var log progressLog
		cs, ss, done := progressRelay(t, nil, func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
			return Splice(ctx, a, b, &SpliceOptions{
				OnProgress: func(p SpliceProgress) {
					log.observe(p)
					if p.Direction == SpliceAtoB && p.Final {
						mu.Lock()
						order = append(order, "final")
						mu.Unlock()
					}
				},
				OnEventAtoB: func(e SpliceEvent) {
					if e.Name == SpliceDirectionFinished {
						mu.Lock()
						order = append(order, "finished")
						mu.Unlock()
					}
				},
			})
		})
		if _, err := cs.Write([]byte("hello")); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 5)
		if _, err := io.ReadFull(ss, buf); err != nil {
			t.Fatal(err)
		}
		cs.Reset(7)
		_, _ = io.ReadAll(ss)
		endBtoA(t, cs, ss)
		res := <-done
		log.check(t, res)
		if res.AtoB.End.Kind != SpliceReset || res.AtoB.Bytes != 5 || len(order) != 2 || order[0] != "final" {
			t.Fatalf("result %+v, order %v", res.AtoB, order)
		}
	})
}

// P-PACKETS-DATAGRAM, P-PACKETS-OPAQUE: in SplicePackets a DATAGRAM
// capsule's payload counts as datagram bytes, an opaque capsule's Value as
// Bytes, and no header in either.
func TestSpliceProgressPacketUnits(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		var log progressLog
		cs, ss, done := progressRelay(t, &zmux.Config{EnableDatagrams: true}, func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
			return SplicePackets(ctx, a, b, &SpliceOptions{OnProgress: log.observe})
		})
		raw := append(varint.AppendVarint(varint.AppendVarint(nil, 0x29), 3), "xyz"...)
		raw = append(wire.AppendCapsuleHeader(raw, wire.CapsuleDatagram, 9, 7), "capsule"...)
		if _, err := cs.Write(raw); err != nil {
			t.Fatal(err)
		}
		_ = cs.Close()
		if got, err := io.ReadAll(ss); err != nil || !bytes.Equal(got, raw) {
			t.Fatalf("%x, %v", got, err)
		}
		endBtoA(t, cs, ss)
		res := <-done
		log.check(t, res)
		if res.AtoB.Bytes != 3 || res.AtoB.DatagramBytes != 7 || res.AtoB.CompleteOutputBytes != uint64(len(raw)) {
			t.Fatalf("result %+v", res.AtoB)
		}
	})
}

// P-ALLOC, P-SEALED: without an observer a count is a field update; a
// count after the final notification is a defect.
func TestSpliceProgressAccumulator(t *testing.T) {
	p := newSpliceProgress(SpliceAtoB, nil)
	if n := testing.AllocsPerRun(100, func() { p.addBytes(1); p.addDatagram(1) }); n != 0 {
		t.Fatalf("%v allocations", n)
	}
	q := newSpliceProgress(SpliceBtoA, func(SpliceProgress) {})
	q.addBytes(3)
	q.finish()
	if b, _ := q.load(); b != 3 {
		t.Fatal(b)
	}
	if !q.sealed {
		t.Fatal("final notification left progress open")
	}
}

// Bytes sent again by multipath reinjection lie below the completion
// point: a splice into a stream whose pipe is blackholed and then cut
// (in memory, scripted) counts every byte once.
func TestSpliceProgressCountsReinjectedOnce(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		e := newMemMPEnv(t, mpConfig(), mpConfig())
		ctx := t.Context()
		p, rl := e.addRelayedPipe(t, zmux.PipeOptions{})
		sp := waitTestAttachment(t, ctx, p, e.server)
		// Data takes the relayed pipe; no redundant copies, so the cut
		// pipe owes what it carried and that is reinjected.
		if err := e.client.Tuning().SetScheduler(zmux.DirectionSendOnly, zmux.SchedulerCustom(preferPipe(p.ID()))); err != nil {
			t.Fatal(err)
		}
		st, err := e.client.OpenBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		st.SetRedundant(false)
		if _, err := st.Write([]byte{0}); err != nil {
			t.Fatal(err)
		}
		ss, err := e.server.AcceptBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.New()
		read := make(chan int64, 1)
		go func() {
			n, _ := io.Copy(sum, ss)
			read <- n
		}()
		a, b := net.Pipe()
		cfg := bubbleConfig()
		src, rin := pair(t, a, b, cfg, cfg)
		cs, err := src.OpenBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := cs.Flush(); err != nil {
			t.Fatal(err)
		}
		in, err := rin.AcceptBi(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var log progressLog
		done := make(chan SpliceResult, 1)
		go func() {
			res, _ := Splice(ctx, in, st, &SpliceOptions{OnProgress: log.observe})
			done <- res
		}()
		synctest.Wait()
		rl.Blackhole(true, true)
		chunk := bytes.Repeat([]byte{7}, 4<<10)
		total := int64(0)
		for range 16 {
			if _, err := cs.Write(chunk); err != nil {
				t.Fatal(err)
			}
			total += int64(len(chunk))
		}
		synctest.Wait() // sent into the black hole
		rl.CutAll()
		waitTestSignal(t, sp.Done(), "acceptor's failed pipe")
		if _, err := cs.Write(chunk); err != nil {
			t.Fatal(err)
		}
		total += int64(len(chunk))
		_ = cs.Close()
		if n := <-read; n != total+1 {
			t.Fatalf("read %d of %d bytes", n, total+1)
		}
		_ = ss.Close()
		if _, err := io.ReadAll(cs); err != nil {
			t.Fatal(err)
		}
		res := <-done
		log.check(t, res)
		if r := e.client.Diagnostics().BytesReinjected; r == 0 || res.AtoB.Bytes != uint64(total) {
			t.Fatalf("reinjected %d, spliced %d of %d", r, res.AtoB.Bytes, total)
		}
	})
}

// P-FINAL-ONCE: whatever ends a direction, it issues exactly one final
// notification, last, with the result's values, also with no increment.
func TestSpliceProgressFinalOnceEveryEnd(t *testing.T) {
	failHook := func(context.Context, SpliceUnit) (SpliceDecision, error) {
		return SpliceDecision{}, errors.New("hook")
	}
	// A wait that is never resumed expires (the bubble's clock).
	waitHook := func(context.Context, SpliceUnit) (SpliceDecision, error) {
		return SpliceDecision{Wait: SpliceWait{Resume: make(chan struct{}), Expiry: time.Millisecond}}, nil
	}
	for _, c := range []struct {
		act  func(cancel context.CancelFunc, cs, ss *zmux.Stream)
		name string
		opts SpliceOptions
		end  SpliceEndKind
	}{
		{name: "finished-empty", opts: SpliceOptions{}, end: SpliceFinished, act: func(_ context.CancelFunc, cs, _ *zmux.Stream) { _ = cs.Close() }},
		{name: "half-closed", opts: SpliceOptions{}, end: SpliceFinished, act: func(_ context.CancelFunc, cs, _ *zmux.Stream) {
			_, _ = cs.Write([]byte("data"))
			_ = cs.Close()
		}},
		{name: "reset", opts: SpliceOptions{}, end: SpliceReset, act: func(_ context.CancelFunc, cs, _ *zmux.Stream) {
			_, _ = cs.Write([]byte("data"))
			synctest.Wait()
			cs.Reset(9)
		}},
		{name: "stopped", opts: SpliceOptions{}, end: SpliceStopped, act: func(_ context.CancelFunc, cs, ss *zmux.Stream) {
			_, _ = cs.Write([]byte("data"))
			synctest.Wait()
			ss.Stop(5)
			synctest.Wait()
			_, _ = cs.Write([]byte("more"))
		}},
		{name: "cancelled", opts: SpliceOptions{}, end: SpliceCancelled, act: func(cancel context.CancelFunc, cs, _ *zmux.Stream) {
			_, _ = cs.Write([]byte("data"))
			synctest.Wait()
			cancel()
		}},
		{name: "hook-failed", opts: SpliceOptions{HooksAtoB: SpliceHooks{Stream: []SpliceHook{failHook}}}, end: SpliceHookFailed,
			act: func(_ context.CancelFunc, cs, _ *zmux.Stream) { _, _ = cs.Write([]byte("data")) }},
		{name: "wait-timeout", opts: SpliceOptions{HooksAtoB: SpliceHooks{Stream: []SpliceHook{waitHook}}}, end: SpliceWaitTimeout,
			act: func(_ context.CancelFunc, cs, _ *zmux.Stream) { _, _ = cs.Write([]byte("data")) }},
		{name: "limiter-failed", opts: SpliceOptions{AtoB: failLimiter{}}, end: SpliceLimiterFailed,
			act: func(_ context.CancelFunc, cs, _ *zmux.Stream) { _, _ = cs.Write([]byte("data")) }},
	} {
		t.Run(c.name, func(t *testing.T) {
			leakcheck.Check(t)
			synctest.Test(t, func(t *testing.T) {
				var log progressLog
				opts := c.opts
				opts.OnProgress = log.observe
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				cs, ss, done := progressRelay(t, nil, func(_ context.Context, a, b *zmux.Stream) (SpliceResult, error) {
					return Splice(ctx, a, b, &opts)
				})
				c.act(cancel, cs, ss)
				_, _ = io.ReadAll(ss)
				_ = ss.Close()
				_, _ = io.ReadAll(cs)
				res := <-done
				log.check(t, res)
				if res.AtoB.End.Kind != c.end {
					t.Fatalf("end %v, want %v", res.AtoB.End, c.end)
				}
			})
		})
	}
}

// P-CUT-CAPSULE: a DATAGRAM capsule cut by a reset before its last byte
// counts in neither field.
func TestSpliceProgressCutCapsule(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		var log progressLog
		cs, ss, done := progressRelay(t, &zmux.Config{EnableDatagrams: true}, func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
			return SplicePackets(ctx, a, b, &SpliceOptions{OnProgress: log.observe})
		})
		raw := append(wire.AppendCapsuleHeader(nil, wire.CapsuleDatagram, 1, 7), "cap"...)
		if _, err := cs.Write(raw); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		cs.Reset(3)
		_, _ = io.ReadAll(ss)
		endBtoA(t, cs, ss)
		res := <-done
		log.check(t, res)
		if res.AtoB.Bytes != 0 || res.AtoB.DatagramBytes != 0 {
			t.Fatalf("result %+v", res.AtoB)
		}
	})
}

// P-BLOCK-SESSION: an observer blocked in its call holds no session lock:
// other streams of both sessions of the direction keep moving.
func TestSpliceProgressBlockedObserverHoldsNoSession(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		var once sync.Once
		a1, b1 := net.Pipe()
		cfg := bubbleConfig()
		client, rin := pair(t, a1, b1, cfg, cfg)
		a2, b2 := net.Pipe()
		rout, server := pair(t, a2, b2, cfg, cfg)
		ctx := t.Context()
		cs, ss, done := relayStreams(t, ctx, client, rin, rout, server, func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
			return Splice(ctx, a, b, &SpliceOptions{OnProgress: func(p SpliceProgress) {
				if p.Direction == SpliceAtoB && !p.Final {
					once.Do(func() { <-release })
				}
			}})
		})
		if _, err := cs.Write([]byte("a")); err != nil {
			t.Fatal(err)
		}
		synctest.Wait() // the observer is blocked
		for _, s := range [][2]*zmux.Conn{{client, rin}, {server, rout}} {
			o, err := s[0].OpenBi(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := o.Write([]byte("side")); err != nil {
				t.Fatal(err)
			}
			_ = o.Close()
			in, err := s[1].AcceptBi(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := io.ReadAll(in); err != nil || string(got) != "side" {
				t.Fatalf("side stream: %q, %v", got, err)
			}
		}
		close(release)
		_ = cs.Close()
		if _, err := io.ReadAll(ss); err != nil {
			t.Fatal(err)
		}
		endBtoA(t, cs, ss)
		<-done
	})
}

// P-ORDER, P-FINAL-BEFORE-RETURN on the relay: a FIN-ended direction issues
// its final after DirectionFinished (its datagrams can still complete),
// every notification is one completion (no coalescing), and SplicePackets
// and controller Wait return only after the final calls returned.
func TestSpliceProgressRelayFinEndedAndReturn(t *testing.T) {
	for _, entry := range []string{"wait", "packets"} {
		t.Run(entry, func(t *testing.T) {
			leakcheck.Check(t)
			synctest.Test(t, func(t *testing.T) { testProgressRelayFin(t, entry) })
		})
	}
}

func testProgressRelayFin(t *testing.T, entry string) {
	t.Helper()
	var mu sync.Mutex
	var order []string
	var log progressLog
	release := make(chan struct{})
	note := func(s string) {
		mu.Lock()
		order = append(order, s)
		mu.Unlock()
	}
	opts := &SpliceOptions{
		Chunk: 4,
		OnProgress: func(p SpliceProgress) {
			log.observe(p)
			if p.Direction == SpliceAtoB && p.Final {
				note("final")
				<-release
			}
		},
		OnEventAtoB: func(e SpliceEvent) {
			if e.Name == SpliceDirectionFinished {
				note("finished")
			}
		},
	}
	cs, ss, done := progressRelay(t, &zmux.Config{EnableDatagrams: true}, func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
		if entry == "packets" {
			return SplicePackets(ctx, a, b, opts)
		}
		c, err := StartSplice(ctx, a, b, opts)
		if err != nil {
			return SpliceResult{}, err
		}
		return c.Wait(context.Background())
	})
	var data []byte
	var want []uint64
	for i := range 3 {
		// One opaque capsule per write; each is read before the next, so
		// every completion is its own notification.
		v := []byte{byte('a' + i), 'b', 'c'}
		capsule := append(varint.AppendVarint(varint.AppendVarint(nil, 0x29), uint64(len(v))), v...)
		if entry != "packets" {
			capsule = v
		}
		if _, err := cs.Write(capsule); err != nil {
			t.Fatal(err)
		}
		data = append(data, capsule...)
		buf := make([]byte, len(capsule))
		if _, err := io.ReadFull(ss, buf); err != nil {
			t.Fatal(err)
		}
		want = append(want, uint64(3*(i+1)))
	}
	_ = cs.Close()
	if _, err := io.ReadAll(ss); err != nil {
		t.Fatal(err)
	}
	_ = ss.Close()
	if _, err := io.ReadAll(cs); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	select {
	case <-done:
		t.Fatal("returned before the final call returned")
	default:
	}
	close(release)
	res := <-done
	log.check(t, res)
	var seq []uint64
	for _, p := range log.got[0] {
		if !p.Final {
			seq = append(seq, p.Bytes)
		}
	}
	if !slicesEqual(seq, want) || len(order) != 2 || order[0] != "finished" || order[1] != "final" || res.AtoB.End.Kind != SpliceFinished {
		t.Fatalf("progress %v (%v), order %v, end %v; data %q", seq, want, order, res.AtoB.End, data)
	}
}
