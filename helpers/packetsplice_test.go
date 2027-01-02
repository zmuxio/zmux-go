package helpers

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/djylb/timeshim"

	"github.com/zmuxio/zmux-go"
	"github.com/zmuxio/zmux-go/internal/leakcheck"
	"github.com/zmuxio/zmux-go/varint"
)

// packetRelayEnv is client -> relay -> server with datagrams on the first
// hop; the second hop has none ("off"), runs in cleartext ("tcp") or over TLS
// ("tls"), whose smaller records give it a smaller datagram bound.
func packetRelayEnv(t *testing.T, hop2 string) (client, relayIn, relayOut, server *zmux.Conn) {
	t.Helper()
	return packetRelayOn(t, hop2, func() (net.Conn, net.Conn) { return tcpPair(t) })
}

func packetRelayOn(t *testing.T, hop2 string, carrier func() (net.Conn, net.Conn)) (client, relayIn, relayOut, server *zmux.Conn) {
	t.Helper()
	cfg := &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(timeshim.Real)}, EnableDatagrams: true, Datagram: zmux.DatagramConfig{QueueDelay: -1}}
	a1, b1 := carrier()
	client, relayIn = pair(t, a1, b1, cfg, cfg)
	a2, b2 := carrier()
	if hop2 == "tls" {
		srv, cli := selfSignedTLS(t)
		a2, b2 = tls.Client(a2, cli), tls.Server(b2, srv)
	}
	peer := *cfg
	peer.EnableDatagrams = hop2 != "off"
	relayOut, server = pair(t, a2, b2, cfg, &peer)
	return client, relayIn, relayOut, server
}

// relayStreams opens client -> relay -> server and runs fwd on the relay.
func relayStreams(t *testing.T, ctx context.Context, client, rin, rout, server *zmux.Conn, fwd func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error)) (cs, ss *zmux.Stream, res <-chan SpliceResult) {
	t.Helper()
	done := make(chan SpliceResult, 1)
	go func() {
		in, err := rin.AcceptBi(ctx)
		if err != nil {
			return
		}
		out, err := rout.OpenBi(ctx)
		if err != nil {
			return
		}
		_ = out.Flush()
		r, _ := fwd(ctx, in, out)
		done <- r
	}()
	cs, err := client.OpenBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := cs.Flush(); err != nil {
		t.Fatal(err)
	}
	ss, err = server.AcceptBi(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return cs, ss, done
}

// TestSplicePacketsConvertsDatagrams (lock 9: off, and tls = above the
// record bound only, converted like any datagram the hop cannot send): datagrams that the second hop
// cannot carry arrive as capsules, those it can stay datagrams; capsules
// and an unknown capsule type pass through unchanged.
func TestSplicePacketsConvertsDatagrams(t *testing.T) {
	for _, hop2 := range []string{"off", "tcp", "tls"} {
		t.Run(hop2, func(t *testing.T) {
			leakcheck.Check(t)
			synctest.Test(t, func(t *testing.T) { testSplicePacketsConverts(t, hop2) })
		})
	}
}

func testSplicePacketsConverts(t *testing.T, hop2 string) {
	t.Helper()
	client, rin, rout, server := packetRelayOn(t, hop2, net.Pipe)
	ctx := t.Context()
	cs, ss, done := relayStreams(t, ctx, client, rin, rout, server,
		func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
			return SplicePackets(ctx, a, b, nil)
		})
	// An unknown capsule (type 0x29), written as raw bytes first.
	unknown := varint.AppendVarint(varint.AppendVarint(nil, 0x29), 3)
	if _, err := cs.Write(append(unknown, "xyz"...)); err != nil {
		t.Fatal(err)
	}
	w := mustPackets(t, cs, &zmux.PacketOptions{Policy: zmux.PacketDatagramOnly})
	r := mustPackets(t, ss, nil)
	// The largest datagram of the first hop: above the second hop's
	// bound only over TLS.
	dg := bytes.Repeat([]byte{0x5a}, cs.MaxDatagramPayload(4))
	bigFits := hop2 == "tcp" && len(dg) <= ss.MaxDatagramPayload(4)
	// Complete each datagram probe before offering more input. A pending
	// fallback may be dropped when the source has reliable data ready.
	read := func(id uint64, datagram bool, data []byte) {
		t.Helper()
		pk, err := r.ReceivePacket(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if pk.ContextID != id || pk.Datagram != datagram || !bytes.Equal(pk.Data, data) {
			t.Fatalf("packet context=%d datagram=%v size=%d, want context=%d datagram=%v size=%d",
				pk.ContextID, pk.Datagram, len(pk.Data), id, datagram, len(data))
		}
	}
	synctest.Wait() // The unknown capsule has been forwarded.
	if err := w.SendPacket(ctx, 4, dg, zmux.DatagramSendOptions{}); err != nil {
		t.Fatal(err)
	}
	read(4, bigFits, dg) // over TLS: above the record bound, so a capsule (M03)
	if err := w.SendPacket(ctx, 5, []byte("small"), zmux.DatagramSendOptions{}); err != nil {
		t.Fatal(err)
	}
	read(5, hop2 != "off", []byte("small"))
	so := mustPackets(t, cs, &zmux.PacketOptions{Policy: zmux.PacketStreamOnly})
	if err := so.SendPacket(ctx, 6, []byte("capsule"), zmux.DatagramSendOptions{}); err != nil {
		t.Fatal(err)
	}
	read(6, false, []byte("capsule"))
	if st := r.Stats(); st.SkippedCapsules != 1 {
		t.Fatalf("receiver stats %+v", st)
	}
	_ = cs.Close()
	if _, err := r.ReceivePacket(ctx, nil); !errors.Is(err, io.EOF) {
		t.Fatalf("after FIN: %v", err)
	}
	_ = ss.Close()
	if _, err := io.ReadAll(cs); err != nil {
		t.Fatal(err)
	}
	res := <-done
	ab := res.AtoB
	// DATAGRAM capsule payload counts as datagram bytes, the unknown
	// capsule's Value as Bytes, no capsule header in either.
	enc, dropped, sent := uint64(0), uint64(0), uint64(len(dg)+5+7)
	switch hop2 {
	case "off":
		enc = 2
	case "tls":
		enc = 1
	}
	if ab.End.Kind != SpliceFinished || res.BtoA.End.Kind != SpliceFinished || ab.DatagramsAsCapsules != enc ||
		ab.DatagramBytes != sent || ab.Bytes != 3 || spliceTestDropCount(ab.Drops) != dropped {
		t.Fatalf("result %+v", res)
	}
}

// TestSpliceForwardsDatagramsBeforeFin: datagrams that reached the relay
// ahead of the source's FIN reach the receiver ahead of its end, as
// datagrams or as capsules, also when a limiter grants each one.
func TestSpliceForwardsDatagramsBeforeFin(t *testing.T) {
	for _, hop2 := range []string{"off", "tcp"} {
		for _, limited := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s limited=%v", hop2, limited), func(t *testing.T) {
				leakcheck.Check(t)
				synctest.Test(t, func(t *testing.T) { testSpliceDatagramsBeforeFin(t, hop2, limited) })
			})
		}
	}
}

func testSpliceDatagramsBeforeFin(t *testing.T, hop2 string, limited bool) {
	t.Helper()
	client, rin, rout, server := packetRelayOn(t, hop2, net.Pipe)
	ctx := t.Context()
	opts := &SpliceOptions{}
	if limited {
		opts.AtoB = dropLimiter{size: 1 << 20}
	}
	arrived := make(chan struct{})
	cs, ss, done := relayStreams(t, ctx, client, rin, rout, server,
		func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
			<-arrived
			return SplicePackets(ctx, a, b, opts)
		})
	w, r := mustPackets(t, cs, nil), mustPackets(t, ss, nil)
	want := []string{"one", "two", "three"}
	for _, p := range want {
		if err := w.SendPacket(ctx, 0, []byte(p), zmux.DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	synctest.Wait() // The relay's input holds the datagrams and the FIN.
	close(arrived)
	var got []string
	for range want {
		pk, err := r.ReceivePacket(ctx, nil)
		if err != nil {
			t.Fatalf("after %q: %v", got, err)
		}
		if pk.Datagram != (hop2 == "tcp") {
			t.Fatalf("after %q: datagram=%v", got, pk.Datagram)
		}
		got = append(got, string(pk.Data))
	}
	// Grants may complete in any order.
	slices.Sort(got)
	if !slices.Equal(got, []string{"one", "three", "two"}) {
		t.Fatalf("packets %q", got)
	}
	if _, err := r.ReceivePacket(ctx, nil); !errors.Is(err, io.EOF) {
		t.Fatalf("after the last packet: %v", err)
	}
	_ = ss.Close()
	if _, err := io.ReadAll(cs); err != nil {
		t.Fatal(err)
	}
	if ab := (<-done).AtoB; ab.End.Kind != SpliceFinished || ab.DatagramBytes != 11 || spliceTestDropCount(ab.Drops) != 0 {
		t.Fatalf("result %+v", ab)
	}
}

func TestSplicePacketsDirectionalPolicies(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		client, rin, rout, server := packetRelayOn(t, "tls", net.Pipe)
		ctx := t.Context()
		cs, ss, done := relayStreams(t, ctx, client, rin, rout, server,
			func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
				return SplicePackets(ctx, a, b, &SpliceOptions{
					PacketPolicyAtoB: zmux.PacketDatagramOnly,
					PacketPolicyBtoA: zmux.PacketStreamOnly,
				})
			})
		const id = 4
		big := ss.MaxDatagramPayload(id) + 1
		if big > cs.MaxDatagramPayload(id) {
			t.Fatalf("oversized probe of %d bytes must fit the first hop", big)
		}
		if err := cs.TrySendDatagram(id, make([]byte, big), zmux.DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()

		cr, sr := mustPackets(t, cs, nil), mustPackets(t, ss, nil)
		check := func(src *zmux.Stream, dst *zmux.PacketStream, wantDatagram bool) {
			t.Helper()
			if err := src.TrySendDatagram(id, []byte("small"), zmux.DatagramSendOptions{}); err != nil {
				t.Fatal(err)
			}
			synctest.Wait()
			p, err := dst.ReceivePacket(ctx, nil)
			if err != nil || p.ContextID != id || string(p.Data) != "small" || p.Datagram != wantDatagram {
				t.Fatalf("packet context=%d size=%d datagram=%v, want %d/5/%v: %v",
					p.ContextID, len(p.Data), p.Datagram, id, wantDatagram, err)
			}
		}
		check(cs, sr, true)
		check(ss, cr, false)
		if err := ss.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := cr.ReceivePacket(ctx, nil); !errors.Is(err, io.EOF) {
			t.Fatalf("reverse FIN: %v", err)
		}
		check(ss, cr, true)
		if err := cs.Close(); err != nil {
			t.Fatal(err)
		}
		if _, err := sr.ReceivePacket(ctx, nil); !errors.Is(err, io.EOF) {
			t.Fatalf("forward FIN: %v", err)
		}
		res := <-done
		ab, ba := res.AtoB, res.BtoA
		if ab.DatagramsAsCapsules != 0 || ab.Drops[SpliceDropTooLarge] != 1 || spliceTestDropCount(ab.Drops) != 1 ||
			ab.DatagramBytes != 5 || ba.DatagramsAsCapsules != 1 || spliceTestDropCount(ba.Drops) != 0 || ba.DatagramBytes != 10 {
			t.Fatalf("AtoB %+v; BtoA %+v", ab, ba)
		}
	})
}

func TestSpliceRejectsPacketPolicy(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		client, rin, rout, server := packetRelayOn(t, "tcp", net.Pipe)
		_, a := openSpliceTestPair(t, client, rin)
		b, _ := openSpliceTestPair(t, rout, server)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		for _, opts := range []SpliceOptions{
			{PacketPolicyAtoB: zmux.PacketDatagramOnly},
			{PacketPolicyBtoA: zmux.PacketStreamOnly, OnEventBtoA: func(SpliceEvent) {}},
		} {
			if _, err := Splice(ctx, a, b, &opts); !errors.Is(err, zmux.ErrInvalidConfig) {
				t.Fatalf("Splice with packet policy: %v", err)
			}
		}
		if _, err := SplicePackets(ctx, a, b, &SpliceOptions{PacketPolicyBtoA: zmux.PacketDatagramOnly + 1}); !errors.Is(err, zmux.ErrInvalidConfig) {
			t.Fatalf("SplicePackets with unknown policy: %v", err)
		}
	})
}

func TestSplicePacketFallbackYieldsToReliableSource(t *testing.T) {
	// A prior fallback completed and the relay observed reliable input
	// before attempting to admit the next datagram as a capsule.
	d := spliceRelay{preferSource: true}
	d.source.Ready = 1
	g := spliceGroup{meta: SpliceMeta{Kind: SpliceDatagram}}
	d.queueDatagramCapsules(t.Context(), &g)
	if d.result.Drops[SpliceDropBlocked] != 1 || len(d.pendingReliable) != 0 {
		t.Fatalf("fallback disposition: drops=%v pending=%d", d.result.Drops, len(d.pendingReliable))
	}
}

// The splice reports malformed capsules on the two affected halves.
func TestSplicePacketsMalformed(t *testing.T) {
	leakcheck.Check(t)
	client, rin, rout, server := packetRelayEnv(t, "tcp")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cs, ss, done := relayStreams(t, ctx, client, rin, rout, server,
		func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
			return SplicePackets(ctx, a, b, nil)
		})
	if _, err := cs.Write([]byte{0x00, 0x06, 0x00, 'a'}); err != nil {
		t.Fatal(err)
	}
	_ = cs.Close()
	got, err := io.ReadAll(ss)
	var se *zmux.StreamError
	if !errors.As(err, &se) || se.ErrorCode != zmux.StreamPacketError {
		t.Fatalf("truncated: %x %v", got, err)
	}
	_ = ss.Close()
	if _, err := io.ReadAll(cs); err != nil {
		t.Fatal(err)
	}
	if res := <-done; res.AtoB.End != (SpliceEnd{Kind: SplicePacketError, Code: zmux.StreamPacketError}) {
		t.Fatalf("result %+v", res)
	}
}

// dropLimiter refuses datagrams of one size and allows everything else.
type dropLimiter struct{ size int }

func (dropLimiter) MaxBurstBytes() int64 { return -1 }

func (l dropLimiter) Acquire(_ context.Context, _, maxBytes int64) (int64, error) {
	return maxBytes, nil
}
func (l dropLimiter) TryAcquire(_, maxBytes int64) (int64, error) {
	if maxBytes == int64(l.size) {
		return 0, errors.New("refused")
	}
	return maxBytes, nil
}
func (dropLimiter) Refund(_ int64) {}

// TestSpliceDatagramDropCauses: Splice counts a datagram too large for the
// next hop and one its limiter refused apart, within DatagramsDropped.
func TestSpliceDatagramDropCauses(t *testing.T) {
	leakcheck.Check(t)
	client, rin, rout, server := packetRelayEnv(t, "tls")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// The mirror reports each drop once the direction has counted it.
	drops, err := NewSpliceMirror(SpliceMirrorOptions{Items: 8, BackingBytes: 1 << 16, Every: 1, Phases: SpliceMirrorDrop})
	if err != nil {
		t.Fatal(err)
	}
	opts := &SpliceOptions{AtoB: dropLimiter{size: 200}, MirrorAtoB: drops}
	cs, ss, done := relayStreams(t, ctx, client, rin, rout, server,
		func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) { return Splice(ctx, a, b, opts) })
	// Fits the first hop, not the second (TLS records).
	big := make([]byte, ss.MaxDatagramPayload(0)+1)
	if len(big) > cs.MaxDatagramPayload(0) {
		t.Fatalf("bounds %d, %d", cs.MaxDatagramPayload(0), ss.MaxDatagramPayload(0))
	}
	for _, p := range [][]byte{big, make([]byte, 200)} {
		if err := cs.TrySendDatagram(0, p, zmux.DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	// Both are dropped and counted before "last" is sent: a datagram still
	// waiting for its limiter grant when the splice ends is discarded
	// with the direction, not counted as a drop.
	for range 2 {
		if _, err := drops.Next(ctx); err != nil {
			t.Fatal("drops never observed:", err)
		}
	}
	if err := cs.TrySendDatagram(0, []byte("last"), zmux.DatagramSendOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, p, err := ss.ReceiveDatagram(ctx); err != nil || string(p) != "last" {
		t.Fatalf("forwarded datagram %q, %v", p, err)
	}
	_ = cs.Close()
	_ = ss.Close()
	if _, err := io.ReadAll(ss); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(cs); err != nil {
		t.Fatal(err)
	}
	ab := (<-done).AtoB
	if ab.Drops[SpliceDropLimiter] != 1 || spliceTestDropCount(ab.Drops) != 2 || ab.Drops[SpliceDropTooLarge] != 1 || ab.DatagramBytes != 4 {
		t.Fatalf("AtoB %+v", ab)
	}
}

// failLimiter fails every Acquire, as an exhausted budget does.
type failLimiter struct{}

func (failLimiter) MaxBurstBytes() int64 { return -1 }

func (failLimiter) Acquire(_ context.Context, _, _ int64) (int64, error) {
	return 0, errors.New("budget exhausted")
}
func (failLimiter) TryAcquire(_, _ int64) (int64, error) { return 0, errors.New("budget exhausted") }
func (failLimiter) Refund(_ int64)                       {}

// TestSpliceLimiterFailed: a failed Acquire ends its direction
// SpliceLimiterFailed, resetting the downstream and stopping the upstream
// with ZMUX_CANCELLED, while the other direction goes on and the call
// returns its result.
func TestSpliceLimiterFailed(t *testing.T) {
	for _, packets := range []bool{false, true} {
		t.Run(fmt.Sprint("packets=", packets), func(t *testing.T) {
			leakcheck.Check(t)
			client, rin, rout, server := packetRelayEnv(t, "tcp")
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			opts := &SpliceOptions{AtoB: failLimiter{}}
			cs, ss, done := relayStreams(t, ctx, client, rin, rout, server,
				func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
					if packets {
						return SplicePackets(ctx, a, b, opts)
					}
					return Splice(ctx, a, b, opts)
				})
			if _, err := cs.Write([]byte{0x00, 0x02, 0x00, 'x'}); err != nil {
				t.Fatal(err)
			}
			var se *zmux.StreamError
			if _, err := io.ReadAll(ss); !errors.As(err, &se) || se.ErrorCode != zmux.StreamCancelled {
				t.Fatalf("downstream: %v", err)
			}
			if err := waitStreamStop(ctx, cs); !errors.As(err, &se) || se.ErrorCode != zmux.StreamCancelled {
				t.Fatalf("upstream: %v", err)
			}
			// The other direction goes on.
			if _, err := ss.Write([]byte{0x00, 0x05, 0x00, 'b', 'a', 'c', 'k'}); err != nil {
				t.Fatal(err)
			}
			_ = ss.Close()
			got, err := io.ReadAll(cs)
			if err != nil || string(got) != "\x00\x05\x00back" {
				t.Fatalf("other direction: %q, %v", got, err)
			}
			res := <-done
			if res.AtoB.End != (SpliceEnd{Kind: SpliceLimiterFailed}) || res.BtoA.End.Kind != SpliceFinished || res.AtoB.Bytes != 0 {
				t.Fatalf("result %+v", res)
			}
		})
	}
}

// A datagram whose next session does not use stream datagrams is dropped
// and counted in DatagramsDropped alone, not as too large.
func TestSpliceDatagramNotInUseCountsDropped(t *testing.T) {
	leakcheck.Check(t)
	client, rin, rout, server := packetRelayEnv(t, "off")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	calls := make(chan struct{}, 2)
	hook := func(context.Context, SpliceUnit) (SpliceDecision, error) {
		calls <- struct{}{}
		return SpliceDecision{}, nil
	}
	opts := &SpliceOptions{HooksAtoB: SpliceHooks{Datagram: []SpliceHook{hook}}}
	cs, ss, done := relayStreams(t, ctx, client, rin, rout, server,
		func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) { return Splice(ctx, a, b, opts) })
	for _, p := range [][]byte{make([]byte, 10), make([]byte, 5000)} {
		if err := cs.TrySendDatagram(0, p, zmux.DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		select {
		case <-calls:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	_ = cs.Close()
	_ = ss.Close()
	if _, err := io.ReadAll(ss); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(cs); err != nil {
		t.Fatal(err)
	}
	ab := (<-done).AtoB
	if spliceTestDropCount(ab.Drops) != 2 || ab.Drops[SpliceDropTooLarge] != 0 || ab.Drops[SpliceDropLimiter] != 0 || ab.DatagramBytes != 0 {
		t.Fatalf("AtoB %+v", ab)
	}
}

func spliceTestDropCount(counts map[SpliceDropReason]uint64) (n uint64) {
	for _, count := range counts {
		n += count
	}
	return n
}

// Lock 9, peer-bound and order: a datagram above the second hop peer's
// negotiated structural bound, with datagrams still on, is converted to a
// DATAGRAM capsule at a capsule boundary (DatagramsAsCapsules, no drop),
// and arrives between the reliable capsules written before and after it.
func TestSplicePacketsPeerBoundConversionOrder(t *testing.T) {
	leakcheck.Check(t)
	synctest.Test(t, func(t *testing.T) {
		cfg := &zmux.Config{Runtime: zmux.RuntimeConfig{ClockDomain: zmux.NewClockDomain(timeshim.Real)}, EnableDatagrams: true, Datagram: zmux.DatagramConfig{QueueDelay: -1}}
		a1, b1 := net.Pipe()
		client, rin := pair(t, a1, b1, cfg, cfg)
		peer := *cfg
		peer.Datagram.FrameSize = 1200
		a2, b2 := net.Pipe()
		rout, server := pair(t, a2, b2, cfg, &peer)
		ctx := t.Context()
		cs, ss, done := relayStreams(t, ctx, client, rin, rout, server,
			func(ctx context.Context, a, b *zmux.Stream) (SpliceResult, error) {
				return SplicePackets(ctx, a, b, nil)
			})
		so := mustPackets(t, cs, &zmux.PacketOptions{Policy: zmux.PacketStreamOnly})
		do := mustPackets(t, cs, &zmux.PacketOptions{Policy: zmux.PacketDatagramOnly})
		r := mustPackets(t, ss, nil)
		big := bytes.Repeat([]byte{0x5a}, 4000)
		if len(big) > cs.MaxDatagramPayload(2) {
			t.Fatalf("first hop bound %d", cs.MaxDatagramPayload(2))
		}
		if err := so.SendPacket(ctx, 1, []byte("X"), zmux.DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := do.SendPacket(ctx, 2, big, zmux.DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := so.SendPacket(ctx, 3, []byte("Y"), zmux.DatagramSendOptions{}); err != nil {
			t.Fatal(err)
		}
		for _, want := range []struct {
			data []byte
			cx   uint64
		}{{[]byte("X"), 1}, {big, 2}, {[]byte("Y"), 3}} {
			pk, err := r.ReceivePacket(ctx, nil)
			if err != nil {
				t.Fatalf("read packet: %v", err)
			}
			if pk.ContextID != want.cx || pk.Datagram || !bytes.Equal(pk.Data, want.data) {
				t.Fatalf("packet cx %d datagram %v %d bytes; want cx %d", pk.ContextID, pk.Datagram, len(pk.Data), want.cx)
			}
		}
		_ = cs.Close()
		if _, err := r.ReceivePacket(ctx, nil); !errors.Is(err, io.EOF) {
			t.Fatalf("after FIN: %v", err)
		}
		_ = ss.Close()
		if _, err := io.ReadAll(cs); err != nil {
			t.Fatal(err)
		}
		ab := (<-done).AtoB
		if ab.DatagramsAsCapsules != 1 || spliceTestDropCount(ab.Drops) != 0 || ab.DatagramBytes != uint64(len(big))+2 {
			t.Fatalf("result %+v", ab)
		}
	})
}
